use std::collections::{HashMap, HashSet};

use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use chrono::{DateTime, Duration, Utc};
use rand_core::OsRng;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseBackend, DatabaseConnection, DbErr,
    EntityTrait, PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, Set, Statement,
    TransactionTrait,
    sea_query::{Condition, Expr},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::entities::{
    audit_event, bearer_session, jam_agent, local_user, policy_rule, principal, tenant,
};

const SESSION_LIFETIME: Duration = Duration::hours(12);
const TOKEN_PREFIX: &str = "mrr_";
const JAM_ACTIONS: &[&str] = &["jam:heartbeat", "jam:capabilities", "discovery:ingest"];

#[derive(Clone, Debug)]
pub struct AuthContext {
    pub principal_id: Uuid,
    pub tenant_id: Uuid,
    pub kind: String,
    pub is_system_admin: bool,
    pub session_id: Uuid,
}

#[derive(Debug)]
pub enum AuthError {
    Database(DbErr),
    InvalidInput(&'static str),
    AlreadyExists,
    PasswordHash,
}

impl From<DbErr> for AuthError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

impl std::fmt::Display for AuthError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Database(error) => write!(formatter, "{error}"),
            Self::InvalidInput(message) => formatter.write_str(message),
            Self::AlreadyExists => formatter.write_str("username already exists"),
            Self::PasswordHash => formatter.write_str("password hashing operation failed"),
        }
    }
}

impl std::error::Error for AuthError {}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoginInput {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateUserInput {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetUserDisabledInput {
    pub disabled: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResetPasswordInput {
    pub password: String,
}

#[derive(Debug, Serialize)]
pub struct SessionResponse {
    pub access_token: String,
    pub token_type: &'static str,
    pub expires_at: DateTime<Utc>,
    pub principal_id: Uuid,
    pub tenant_id: Uuid,
    pub kind: String,
    pub is_system_admin: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreatePolicyRule {
    pub principal_id: Uuid,
    pub resource_id: Option<Uuid>,
    pub action: String,
    pub effect: String,
}

#[derive(Debug, Serialize)]
pub struct PolicyRule {
    pub id: Uuid,
    pub principal_id: Uuid,
    pub resource_id: Option<Uuid>,
    pub action: String,
    pub effect: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct UserSummary {
    pub principal_id: Uuid,
    pub username: String,
    pub created_at: DateTime<Utc>,
    pub disabled: bool,
}

#[derive(Debug, Serialize)]
pub struct AuditRecord {
    pub id: Uuid,
    pub principal_id: Option<Uuid>,
    pub resource_id: Option<Uuid>,
    pub event_type: String,
    pub metadata: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

impl From<audit_event::Model> for AuditRecord {
    fn from(model: audit_event::Model) -> Self {
        Self {
            id: model.id,
            principal_id: model.principal_id,
            resource_id: model.resource_id,
            event_type: model.event_type,
            metadata: model.metadata,
            created_at: model.created_at,
        }
    }
}

impl From<policy_rule::Model> for PolicyRule {
    fn from(model: policy_rule::Model) -> Self {
        Self {
            id: model.id,
            principal_id: model.principal_id,
            resource_id: model.resource_id,
            action: model.action,
            effect: model.effect,
            created_at: model.created_at,
        }
    }
}

pub async fn bootstrap_admin(
    db: &DatabaseConnection,
    username: Option<String>,
    password: Option<String>,
) -> Result<bool, AuthError> {
    if local_user::Entity::find().count(db).await? > 0 {
        return Ok(false);
    }
    let (username, password) = match (username, password) {
        (Some(username), Some(password)) => (username, password),
        (None, None) => return Ok(false),
        _ => {
            return Err(AuthError::InvalidInput(
                "both MARRON_BOOTSTRAP_USERNAME and MARRON_BOOTSTRAP_PASSWORD are required",
            ));
        }
    };

    let username = validate_username(username)?;
    validate_password(&password)?;
    let password_hash = hash_password(password).await?;
    let transaction = db.begin().await?;
    // Serialise concurrent Core replicas attempting the one-time bootstrap.
    // The lock lives only for this transaction and is independent of table scans.
    transaction
        .execute_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT pg_advisory_xact_lock(684920261201)",
        ))
        .await?;
    if local_user::Entity::find().count(&transaction).await? > 0 {
        transaction.commit().await?;
        return Ok(false);
    }

    let default_tenant = tenant::Entity::find()
        .filter(tenant::Column::Slug.eq("default"))
        .one(&transaction)
        .await?
        .ok_or_else(|| DbErr::RecordNotFound("default tenant".into()))?;
    let now = Utc::now();
    let principal_id = Uuid::new_v4();
    principal::ActiveModel {
        id: Set(principal_id),
        tenant_id: Set(default_tenant.id),
        kind: Set("user".into()),
        is_system_admin: Set(true),
        created_at: Set(now),
    }
    .insert(&transaction)
    .await?;
    local_user::ActiveModel {
        principal_id: Set(principal_id),
        username: Set(username.clone()),
        password_hash: Set(password_hash),
        disabled_at: Set(None),
        created_at: Set(now),
    }
    .insert(&transaction)
    .await?;
    append_audit(
        &transaction,
        default_tenant.id,
        Some(principal_id),
        None,
        "auth.bootstrap_admin_created",
        serde_json::json!({ "username": username }),
    )
    .await?;
    transaction.commit().await?;
    Ok(true)
}

pub async fn login(
    db: &DatabaseConnection,
    input: LoginInput,
) -> Result<Option<SessionResponse>, AuthError> {
    let username = input.username.trim();
    if username.is_empty() || input.password.is_empty() {
        return Ok(None);
    }
    if input.password.len() > 1024 || username.len() > 128 {
        return Ok(None);
    }
    let Some(user) = local_user::Entity::find()
        .filter(local_user::Column::Username.eq(username))
        .filter(local_user::Column::DisabledAt.is_null())
        .one(db)
        .await?
    else {
        // The same Argon2 work is performed for unknown users to reduce
        // username enumeration through response timing.
        let _ = hash_password(input.password).await;
        return Ok(None);
    };
    if !verify_password(input.password, &user.password_hash).await {
        return Ok(None);
    }
    let Some(principal) = principal::Entity::find_by_id(user.principal_id)
        .one(db)
        .await?
    else {
        return Ok(None);
    };
    let transaction = db.begin().await?;
    let session = issue_session(&transaction, &principal).await?;
    append_audit(
        &transaction,
        principal.tenant_id,
        Some(principal.id),
        None,
        "auth.login_succeeded",
        serde_json::json!({}),
    )
    .await?;
    transaction.commit().await?;
    Ok(Some(session))
}

pub async fn issue_session(
    db: &impl ConnectionTrait,
    principal: &principal::Model,
) -> Result<SessionResponse, AuthError> {
    let token = new_token();
    let now = Utc::now();
    let expires_at = now + SESSION_LIFETIME;
    bearer_session::ActiveModel {
        id: Set(Uuid::new_v4()),
        principal_id: Set(principal.id),
        token_hash: Set(hash_token(&token)),
        expires_at: Set(expires_at),
        revoked_at: Set(None),
        created_at: Set(now),
    }
    .insert(db)
    .await?;
    Ok(SessionResponse {
        access_token: token,
        token_type: "Bearer",
        expires_at,
        principal_id: principal.id,
        tenant_id: principal.tenant_id,
        kind: principal.kind.clone(),
        is_system_admin: principal.is_system_admin,
    })
}

pub async fn authenticate(
    db: &DatabaseConnection,
    authorization: Option<&str>,
) -> Result<Option<AuthContext>, DbErr> {
    let Some(token) = authorization
        .and_then(|header| header.strip_prefix("Bearer "))
        .filter(|token| token.starts_with(TOKEN_PREFIX) && token.len() == TOKEN_PREFIX.len() + 64)
    else {
        return Ok(None);
    };

    let Some(session) = bearer_session::Entity::find()
        .filter(bearer_session::Column::TokenHash.eq(hash_token(token)))
        .filter(bearer_session::Column::RevokedAt.is_null())
        .filter(bearer_session::Column::ExpiresAt.gt(Utc::now()))
        .one(db)
        .await?
    else {
        return Ok(None);
    };
    let Some(principal) = principal::Entity::find_by_id(session.principal_id)
        .one(db)
        .await?
    else {
        return Ok(None);
    };
    if principal.kind == "user"
        && local_user::Entity::find_by_id(principal.id)
            .filter(local_user::Column::DisabledAt.is_null())
            .one(db)
            .await?
            .is_none()
    {
        return Ok(None);
    }
    if principal.kind == "jam"
        && jam_agent::Entity::find_by_id(principal.id)
            .filter(jam_agent::Column::RevokedAt.is_null())
            .one(db)
            .await?
            .is_none()
    {
        return Ok(None);
    }

    Ok(Some(AuthContext {
        principal_id: principal.id,
        tenant_id: principal.tenant_id,
        kind: principal.kind,
        is_system_admin: principal.is_system_admin,
        session_id: session.id,
    }))
}

pub async fn logout(db: &impl ConnectionTrait, context: &AuthContext) -> Result<(), DbErr> {
    if let Some(model) = bearer_session::Entity::find_by_id(context.session_id)
        .one(db)
        .await?
    {
        let mut active: bearer_session::ActiveModel = model.into();
        active.revoked_at = Set(Some(Utc::now()));
        active.update(db).await?;
    }
    append_audit(
        db,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "auth.session_revoked",
        serde_json::json!({ "session_id": context.session_id }),
    )
    .await
}

pub async fn delete_policy_rule(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    policy_id: Uuid,
) -> Result<bool, DbErr> {
    let Some(rule) = policy_rule::Entity::find()
        .filter(policy_rule::Column::TenantId.eq(tenant_id))
        .filter(policy_rule::Column::Id.eq(policy_id))
        .one(db)
        .await?
    else {
        return Ok(false);
    };
    // Policy mutation and execution authorization share the Principal row as
    // their serialization point. Callers that mutate Policy must keep this
    // lock in the same transaction as the mutation.
    lock_policy_subject_for_mutation(db, tenant_id, rule.principal_id).await?;
    let result = policy_rule::Entity::delete_many()
        .filter(policy_rule::Column::TenantId.eq(tenant_id))
        .filter(policy_rule::Column::Id.eq(policy_id))
        .exec(db)
        .await?;
    Ok(result.rows_affected > 0)
}

/// Hold a shared lock on the authority subject while a background operation
/// revalidates Policy and commits its external-start marker. Policy/user
/// mutation paths take an exclusive lock on the same row.
pub async fn lock_policy_subject_for_execution(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
) -> Result<(), DbErr> {
    let row = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM principals WHERE tenant_id=$1 AND id=$2 FOR SHARE",
            vec![tenant_id.into(), principal_id.into()],
        ))
        .await?;
    if row.is_none() {
        return Err(DbErr::RecordNotFound("Policy subject Principal".into()));
    }
    Ok(())
}

/// Serialize Policy and user-authority changes with in-flight execution
/// revalidation. This lock must be held in the transaction that performs the
/// mutation; the API mutation routes already use explicit transactions.
pub async fn lock_policy_subject_for_mutation(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
) -> Result<(), DbErr> {
    let row = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM principals WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![tenant_id.into(), principal_id.into()],
        ))
        .await?;
    if row.is_none() {
        return Err(DbErr::RecordNotFound("Policy subject Principal".into()));
    }
    Ok(())
}

pub async fn create_user(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateUserInput,
) -> Result<UserSummary, AuthError> {
    let username = validate_username(input.username)?;
    validate_password(&input.password)?;
    if local_user::Entity::find()
        .filter(local_user::Column::Username.eq(username.clone()))
        .one(db)
        .await?
        .is_some()
    {
        return Err(AuthError::AlreadyExists);
    }

    let password_hash = hash_password(input.password).await?;
    let now = Utc::now();
    let principal_id = Uuid::new_v4();
    principal::ActiveModel {
        id: Set(principal_id),
        tenant_id: Set(tenant_id),
        kind: Set("user".into()),
        is_system_admin: Set(false),
        created_at: Set(now),
    }
    .insert(db)
    .await?;
    local_user::ActiveModel {
        principal_id: Set(principal_id),
        username: Set(username.clone()),
        password_hash: Set(password_hash),
        disabled_at: Set(None),
        created_at: Set(now),
    }
    .insert(db)
    .await?;

    Ok(UserSummary {
        principal_id,
        username,
        created_at: now,
        disabled: false,
    })
}

pub async fn list_users(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<UserSummary>, DbErr> {
    let principals = principal::Entity::find()
        .filter(principal::Column::TenantId.eq(tenant_id))
        .filter(principal::Column::Kind.eq("user"))
        .all(db)
        .await?;
    let ids: Vec<Uuid> = principals.into_iter().map(|item| item.id).collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let users = local_user::Entity::find()
        .filter(local_user::Column::PrincipalId.is_in(ids))
        .order_by_asc(local_user::Column::Username)
        .limit(limit.min(500))
        .all(db)
        .await?;
    Ok(users
        .into_iter()
        .map(|user| UserSummary {
            principal_id: user.principal_id,
            username: user.username,
            created_at: user.created_at,
            disabled: user.disabled_at.is_some(),
        })
        .collect())
}

pub async fn set_user_disabled(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
    disabled: bool,
) -> Result<Option<UserSummary>, AuthError> {
    let Some(principal) = principal::Entity::find_by_id(principal_id)
        .filter(principal::Column::TenantId.eq(tenant_id))
        .filter(principal::Column::Kind.eq("user"))
        .one(db)
        .await?
    else {
        return Ok(None);
    };
    lock_policy_subject_for_mutation(db, tenant_id, principal_id).await?;
    if principal.is_system_admin {
        return Err(AuthError::InvalidInput(
            "the break-glass administrator cannot be disabled",
        ));
    }
    let Some(model) = local_user::Entity::find_by_id(principal_id).one(db).await? else {
        return Ok(None);
    };
    let mut active: local_user::ActiveModel = model.into();
    active.disabled_at = Set(if disabled { Some(Utc::now()) } else { None });
    let updated = active.update(db).await?;
    if disabled {
        bearer_session::Entity::update_many()
            .col_expr(bearer_session::Column::RevokedAt, Expr::value(Utc::now()))
            .filter(bearer_session::Column::PrincipalId.eq(principal_id))
            .filter(bearer_session::Column::RevokedAt.is_null())
            .exec(db)
            .await?;
    }
    Ok(Some(UserSummary {
        principal_id,
        username: updated.username,
        created_at: updated.created_at,
        disabled: updated.disabled_at.is_some(),
    }))
}

pub async fn reset_user_password(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
    input: ResetPasswordInput,
) -> Result<bool, AuthError> {
    validate_password(&input.password)?;
    if principal::Entity::find_by_id(principal_id)
        .filter(principal::Column::TenantId.eq(tenant_id))
        .filter(principal::Column::Kind.eq("user"))
        .one(db)
        .await?
        .is_none()
    {
        return Ok(false);
    }
    let Some(model) = local_user::Entity::find_by_id(principal_id).one(db).await? else {
        return Ok(false);
    };
    let password_hash = hash_password(input.password).await?;
    let mut active: local_user::ActiveModel = model.into();
    active.password_hash = Set(password_hash);
    active.update(db).await?;
    bearer_session::Entity::update_many()
        .col_expr(bearer_session::Column::RevokedAt, Expr::value(Utc::now()))
        .filter(bearer_session::Column::PrincipalId.eq(principal_id))
        .filter(bearer_session::Column::RevokedAt.is_null())
        .exec(db)
        .await?;
    Ok(true)
}

pub async fn authorize(
    db: &impl ConnectionTrait,
    context: &AuthContext,
    action: &str,
    resource_id: Option<Uuid>,
) -> Result<bool, DbErr> {
    authorize_principal(
        db,
        context.tenant_id,
        context.principal_id,
        &context.kind,
        context.is_system_admin,
        action,
        resource_id,
    )
    .await
}

/// Evaluate a Principal's policy without constructing an authenticated
/// request context. Background workers use this to re-check the immutable
/// requester authority while retaining their own system execution identity.
pub async fn authorize_principal(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
    principal_kind: &str,
    is_system_admin: bool,
    action: &str,
    resource_id: Option<Uuid>,
) -> Result<bool, DbErr> {
    if principal_kind == "jam" && !JAM_ACTIONS.contains(&action) {
        return Ok(false);
    }
    let matching = policy_rule::Entity::find()
        .filter(policy_rule::Column::TenantId.eq(tenant_id))
        .filter(policy_rule::Column::PrincipalId.eq(principal_id))
        .filter(policy_rule::Column::Action.eq(action))
        .filter(
            Condition::any()
                .add(policy_rule::Column::ResourceId.is_null())
                .add(resource_id.map_or_else(
                    || Condition::all().add(sea_orm::sea_query::Expr::cust("1 = 0")),
                    |id| Condition::all().add(policy_rule::Column::ResourceId.eq(id)),
                )),
        )
        .all(db)
        .await?;

    if matching.iter().any(|rule| rule.effect == "deny") {
        return Ok(false);
    }
    if is_system_admin {
        return Ok(true);
    }
    if principal_kind == "jam" {
        return Ok(true);
    }
    Ok(matching.iter().any(|rule| rule.effect == "allow"))
}

/// Evaluate several Resource-scoped read actions in one Policy query.
///
/// The result contains an entry for every requested `(action, resource_id)`
/// pair. Its semantics intentionally match `authorize_principal`: a matching
/// deny (global or Resource-scoped) wins over allow and system-admin access;
/// otherwise system admins are allowed, Jam Principals retain their restricted
/// observer behavior, and regular Principals require an explicit allow.
pub async fn authorize_resource_actions(
    db: &impl ConnectionTrait,
    context: &AuthContext,
    actions: &[&str],
    resource_ids: &[Uuid],
) -> Result<HashMap<(String, Uuid), bool>, DbErr> {
    let mut result = HashMap::new();
    if actions.is_empty() || resource_ids.is_empty() {
        return Ok(result);
    }

    let unique_resource_ids: HashSet<Uuid> = resource_ids.iter().copied().collect();
    let unique_actions: HashSet<&str> = actions.iter().copied().collect();
    let query = policy_rule::Entity::find()
        .filter(policy_rule::Column::TenantId.eq(context.tenant_id))
        .filter(policy_rule::Column::PrincipalId.eq(context.principal_id))
        .filter(policy_rule::Column::Action.is_in(unique_actions.iter().copied()))
        .filter(
            Condition::any()
                .add(policy_rule::Column::ResourceId.is_null())
                .add(policy_rule::Column::ResourceId.is_in(unique_resource_ids.iter().copied())),
        );
    // Do not change the order of Policy evaluation: all matching rows are
    // collected so a Resource-specific deny cannot be hidden by a global allow.
    let rules = query.all(db).await?;

    for action in unique_actions {
        for resource_id in &unique_resource_ids {
            let mut matching = rules.iter().filter(|rule| {
                rule.action == action
                    && (rule.resource_id.is_none() || rule.resource_id == Some(*resource_id))
            });
            let has_deny = matching.clone().any(|rule| rule.effect == "deny");
            let denied = has_deny || (context.kind == "jam" && !JAM_ACTIONS.contains(&action));
            let allowed = if denied {
                false
            } else if context.is_system_admin {
                true
            } else if context.kind == "jam" {
                JAM_ACTIONS.contains(&action)
            } else {
                matching.any(|rule| rule.effect == "allow")
            };
            result.insert((action.to_owned(), *resource_id), allowed);
        }
    }

    Ok(result)
}

pub async fn create_policy_rule(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreatePolicyRule,
) -> Result<PolicyRule, AuthError> {
    let action = validate_action(input.action)?;
    let effect = input.effect.trim().to_lowercase();
    if effect != "allow" && effect != "deny" {
        return Err(AuthError::InvalidInput("effect must be allow or deny"));
    }
    let target = principal::Entity::find_by_id(input.principal_id)
        .filter(principal::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
        .ok_or(AuthError::InvalidInput("principal not found in tenant"))?;
    lock_policy_subject_for_mutation(db, tenant_id, input.principal_id).await?;
    if target.kind == "jam" && effect == "allow" && !JAM_ACTIONS.contains(&action.as_str()) {
        return Err(AuthError::InvalidInput(
            "Jam principals may only receive observer permissions",
        ));
    }
    if let Some(resource_id) = input.resource_id
        && crate::entities::resource::Entity::find_by_id(resource_id)
            .filter(crate::entities::resource::Column::TenantId.eq(tenant_id))
            .one(db)
            .await?
            .is_none()
    {
        return Err(AuthError::InvalidInput("resource not found in tenant"));
    }
    let now = Utc::now();
    let model = policy_rule::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant_id),
        principal_id: Set(input.principal_id),
        resource_id: Set(input.resource_id),
        action: Set(action),
        effect: Set(effect),
        created_at: Set(now),
    }
    .insert(db)
    .await?;
    Ok(model.into())
}

pub async fn list_policy_rules(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<PolicyRule>, DbErr> {
    let models = policy_rule::Entity::find()
        .filter(policy_rule::Column::TenantId.eq(tenant_id))
        .order_by_asc(policy_rule::Column::CreatedAt)
        .limit(limit.min(500))
        .all(db)
        .await?;
    Ok(models.into_iter().map(Into::into).collect())
}

pub async fn list_audit_events(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<AuditRecord>, DbErr> {
    let models = audit_event::Entity::find()
        .filter(audit_event::Column::TenantId.eq(tenant_id))
        .order_by_desc(audit_event::Column::CreatedAt)
        .order_by_desc(audit_event::Column::Id)
        .limit(limit.min(500))
        .all(db)
        .await?;
    Ok(models.into_iter().map(Into::into).collect())
}

pub async fn append_audit(
    db: &impl sea_orm::ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Option<Uuid>,
    resource_id: Option<Uuid>,
    event_type: &str,
    metadata: serde_json::Value,
) -> Result<(), DbErr> {
    audit_event::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant_id),
        principal_id: Set(principal_id),
        resource_id: Set(resource_id),
        event_type: Set(event_type.into()),
        metadata: Set(metadata),
        created_at: Set(Utc::now()),
    }
    .insert(db)
    .await?;
    Ok(())
}

pub fn validate_username(username: String) -> Result<String, AuthError> {
    let username = username.trim().to_owned();
    if username.is_empty()
        || username.len() > 128
        || !username
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._@-".contains(&byte))
    {
        return Err(AuthError::InvalidInput(
            "username must be 1-128 ASCII letters, digits, or . _ @ -",
        ));
    }
    Ok(username)
}

fn validate_password(password: &str) -> Result<(), AuthError> {
    if password.chars().count() < 12 || password.len() > 1024 {
        return Err(AuthError::InvalidInput(
            "password must be at least 12 characters and at most 1024 bytes",
        ));
    }
    Ok(())
}

pub fn validate_action(action: String) -> Result<String, AuthError> {
    let action = action.trim().to_lowercase();
    let (Some((namespace, verb)), true) = (action.split_once(':'), !action.is_empty()) else {
        return Err(AuthError::InvalidInput(
            "action must use namespace:verb format",
        ));
    };
    if namespace.is_empty()
        || verb.is_empty()
        || action.matches(':').count() != 1
        || action.len() > 100
        || !action.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b":_-".contains(&byte)
        })
    {
        return Err(AuthError::InvalidInput(
            "action contains invalid characters",
        ));
    }
    Ok(action)
}

async fn hash_password(password: String) -> Result<String, AuthError> {
    tokio::task::spawn_blocking(move || {
        let salt = SaltString::generate(&mut OsRng);
        Argon2::default()
            .hash_password(password.as_bytes(), &salt)
            .map(|hash| hash.to_string())
            .map_err(|_| AuthError::PasswordHash)
    })
    .await
    .map_err(|_| AuthError::PasswordHash)?
}

async fn verify_password(password: String, encoded_hash: &str) -> bool {
    let encoded_hash = encoded_hash.to_owned();
    tokio::task::spawn_blocking(move || {
        let Ok(parsed) = PasswordHash::new(&encoded_hash) else {
            return false;
        };
        Argon2::default()
            .verify_password(password.as_bytes(), &parsed)
            .is_ok()
    })
    .await
    .unwrap_or(false)
}

pub fn generate_secret(prefix: &str) -> String {
    use rand_core::RngCore;
    let mut bytes = [0_u8; 32];
    OsRng.fill_bytes(&mut bytes);
    let mut token = String::with_capacity(prefix.len() + 64);
    token.push_str(prefix);
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(token, "{byte:02x}");
    }
    token
}

pub fn has_secret_shape(secret: &str, prefix: &str) -> bool {
    secret.starts_with(prefix)
        && secret.len() == prefix.len() + 64
        && secret[prefix.len()..]
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
}

pub fn digest_secret(token: &str) -> Vec<u8> {
    Sha256::digest(token.as_bytes()).to_vec()
}

fn new_token() -> String {
    generate_secret(TOKEN_PREFIX)
}

fn hash_token(token: &str) -> Vec<u8> {
    digest_secret(token)
}

#[cfg(test)]
mod tests {
    use super::{
        digest_secret, generate_secret, has_secret_shape, validate_action, validate_username,
    };

    #[test]
    fn validates_usernames_and_policy_actions() {
        assert_eq!(
            validate_username("  operator-1 ".into()).unwrap(),
            "operator-1"
        );
        assert!(validate_username("not a username".into()).is_err());
        assert_eq!(
            validate_action(" Resources:Read ".into()).unwrap(),
            "resources:read"
        );
        assert!(validate_action("all".into()).is_err());
        assert!(validate_action("resources:read:other".into()).is_err());
        assert!(validate_action("resources:read;drop".into()).is_err());
        assert!(validate_action("resources:*".into()).is_err());
    }

    #[test]
    fn opaque_secrets_have_a_fixed_shape_and_are_stored_as_digests() {
        let secret = generate_secret("mrr_");
        assert!(has_secret_shape(&secret, "mrr_"));
        assert!(!has_secret_shape(&secret, "mre_"));
        assert_eq!(digest_secret(&secret).len(), 32);
        assert_ne!(digest_secret(&secret), secret.as_bytes());
    }
}
