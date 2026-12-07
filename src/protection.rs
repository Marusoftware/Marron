//! Source-owned Protection Requests and their deny-monotonic effective policy.
//!
//! Resource rows are the serialization gate for Request mutations and the
//! authoritative Operations checks. Effective Protection is queried live from
//! PostgreSQL and is never materialized as mutable authorization state.

use chrono::{DateTime, Utc};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbErr, FromQueryResult, Statement, TransactionTrait, Value,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use uuid::Uuid;

use crate::{
    auth::{self, AuthContext},
    operations::{self, OperationsError, ResourceProtection},
};

pub const DEFAULT_POLICY_KEY: &str = "protection.default";
pub const DEFAULT_POLICY_VERSION: i32 = 1;

pub const PROTECTION_ACTIONS: [&str; 21] = [
    "discovery:read",
    "discovery:ingest",
    "devices:backup",
    "devices:verify",
    "devices:config",
    "monitoring:read",
    "monitoring:health_check",
    "drift:detect",
    "desired_state:update",
    "operations:plan",
    "operations:preview",
    "operations:approve",
    "operations:apply",
    "operations:verify",
    "operations:rollback",
    "operations:resolve",
    "operations:manual_change",
    "operations:auto_repair",
    "jobs:execute",
    "maintenance:execute",
    "operations:protect",
];

pub fn default_policy_snapshot() -> JsonValue {
    json!({
        "discovery:read": "allow",
        "discovery:ingest": "allow",
        "devices:backup": "allow",
        "devices:verify": "allow",
        "devices:config": "deny",
        "monitoring:read": "allow",
        "monitoring:health_check": "allow",
        "drift:detect": "allow",
        "desired_state:update": "warn",
        "operations:plan": "deny",
        "operations:preview": "deny",
        "operations:approve": "allow",
        "operations:apply": "deny",
        "operations:verify": "deny",
        "operations:rollback": "deny",
        "operations:resolve": "deny",
        "operations:manual_change": "deny",
        "operations:auto_repair": "deny",
        "jobs:execute": "deny",
        "operations:protect": "allow"
    })
}

/// A Maintenance-owned Request enables only this dedicated execution path.
/// Other active Protection owners remain part of the deny-monotonic aggregate.
pub fn maintenance_policy_snapshot() -> JsonValue {
    let mut snapshot = default_policy_snapshot();
    snapshot["maintenance:execute"] = json!("allow");
    snapshot
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Effect {
    Allow,
    Warn,
    Deny,
}

impl Effect {
    fn parse(value: Option<&str>) -> Self {
        match value {
            Some("allow") => Self::Allow,
            Some("warn") => Self::Warn,
            Some("deny") | None => Self::Deny,
            Some(_) => Self::Deny,
        }
    }
}

fn effect_for_action(snapshot: &JsonValue, action: &str) -> Effect {
    if !PROTECTION_ACTIONS.contains(&action) {
        return Effect::Deny;
    }
    Effect::parse(snapshot.get(action).and_then(JsonValue::as_str))
}

fn aggregate_effect<'a>(effects: impl IntoIterator<Item = &'a JsonValue>, action: &str) -> Effect {
    if !PROTECTION_ACTIONS.contains(&action) {
        return Effect::Deny;
    }
    effects
        .into_iter()
        .map(|snapshot| effect_for_action(snapshot, action))
        .fold(Effect::Allow, Effect::max)
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct ProtectionRequestSummary {
    pub id: Uuid,
    pub resource_id: Uuid,
    pub protection_owner_id: Uuid,
    pub owner_kind: String,
    pub owner_work_plan_id: Option<Uuid>,
    pub protection_kind: String,
    pub policy_key: String,
    pub policy_version: i32,
    pub reason: String,
    pub details: Option<String>,
    pub status: String,
    pub created_by_principal_id: Uuid,
    pub created_at: DateTime<Utc>,
    pub effective_from: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub released_by_principal_id: Option<Uuid>,
    pub released_at: Option<DateTime<Utc>>,
    pub release_reason: Option<String>,
    pub version: i64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateWorkPlanProtection {
    pub resource_id: Uuid,
    pub protection_kind: String,
    pub reason: String,
    pub details: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseRequest {
    pub reason: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloseOutDecision {
    pub request_id: Uuid,
    pub decision: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloseOutWorkPlanProtections {
    pub reason: String,
    pub requests: Vec<CloseOutDecision>,
}

#[derive(FromQueryResult)]
struct SnapshotRow {
    id: Uuid,
    protection_owner_id: Uuid,
    owner_kind: String,
    owner_id: Uuid,
    policy_snapshot: JsonValue,
    reason: String,
    protection_kind: String,
}

#[derive(FromQueryResult)]
struct ResourceRow {
    id: Uuid,
}

#[derive(FromQueryResult)]
struct ManualOwner {
    resource_id: Uuid,
    owner_kind: String,
    status: String,
}

#[derive(FromQueryResult)]
struct Authority {
    authority: String,
}

#[derive(FromQueryResult)]
struct DueProtection {
    request_id: Uuid,
    tenant_id: Uuid,
    resource_id: Uuid,
    work_plan_id: Option<Uuid>,
    maintenance_owner_root_id: Option<Uuid>,
}

#[derive(FromQueryResult)]
struct ExpiredProtection {
    id: Uuid,
    tenant_id: Uuid,
    resource_id: Uuid,
    owner_kind: String,
    work_plan_id: Option<Uuid>,
    manual_protection_source_id: Option<Uuid>,
    released_at: DateTime<Utc>,
}

#[derive(FromQueryResult)]
struct LegacyRequestId {
    id: Uuid,
}

pub async fn ensure_action_allowed(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_ids: &[Uuid],
    action: &str,
) -> Result<(), OperationsError> {
    let action_known = PROTECTION_ACTIONS.contains(&action);
    for resource_id in resource_ids {
        let rows: Vec<SnapshotRow> = fetch_all(
            db,
            "SELECT r.id, r.protection_owner_id, o.owner_kind, \
                    COALESCE(o.work_plan_id,o.maintenance_owner_root_id,o.manual_protection_source_id) AS owner_id, \
                    r.policy_snapshot, r.reason, r.protection_kind \
             FROM protection_requests r JOIN protection_request_owners o \
               ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id \
             WHERE r.tenant_id = $1 AND r.resource_id = $2 AND r.status = 'active' \
               AND r.effective_from <= clock_timestamp() \
               AND (r.expires_at IS NULL OR r.expires_at > clock_timestamp()) \
             ORDER BY r.id",
            vec![tenant_id.into(), (*resource_id).into()],
        )
        .await?;
        let aggregate = aggregate_effect(rows.iter().map(|row| &row.policy_snapshot), action);
        let mut contributors = Vec::new();
        if !action_known {
            return Err(OperationsError::Protected(
                *resource_id,
                format!("unknown Protection action '{action}' is denied"),
            ));
        }
        for row in rows {
            let effect = effect_for_action(&row.policy_snapshot, action);
            if effect != Effect::Allow {
                contributors.push(format!(
                    "Request {} (owner {} {} / {}): {}: {} ({})",
                    row.id,
                    row.owner_kind,
                    row.owner_id,
                    row.protection_owner_id,
                    row.protection_kind,
                    row.reason,
                    effect_label(effect)
                ));
            }
        }
        if aggregate == Effect::Deny {
            return Err(OperationsError::Protected(
                *resource_id,
                if contributors.is_empty() {
                    format!("Protection denies action '{action}'")
                } else {
                    format!(
                        "Protection denies action '{action}': {}",
                        contributors.join("; ")
                    )
                },
            ));
        }
        // Warning is intentionally non-blocking. The same result is available
        // to API/UI explanations through evaluate_action below.
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize)]
pub struct ProtectionContribution {
    pub request_id: Uuid,
    pub protection_owner_id: Uuid,
    pub owner_kind: String,
    pub owner_id: Uuid,
    pub protection_kind: String,
    pub reason: String,
    pub effect: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct EffectiveActionDecision {
    pub resource_id: Uuid,
    pub action: String,
    pub effect: String,
    pub contributions: Vec<ProtectionContribution>,
}

pub async fn evaluate_action(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
    action: &str,
) -> Result<EffectiveActionDecision, DbErr> {
    let rows: Vec<SnapshotRow> = fetch_all(
        db,
        "SELECT r.id, r.protection_owner_id, o.owner_kind, \
                COALESCE(o.work_plan_id,o.maintenance_owner_root_id,o.manual_protection_source_id) AS owner_id, \
                r.policy_snapshot, r.reason, r.protection_kind \
         FROM protection_requests r JOIN protection_request_owners o \
           ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id \
         WHERE r.tenant_id = $1 AND r.resource_id = $2 AND r.status = 'active' \
           AND r.effective_from <= clock_timestamp() \
           AND (r.expires_at IS NULL OR r.expires_at > clock_timestamp()) \
         ORDER BY r.id",
        vec![tenant_id.into(), resource_id.into()],
    )
    .await?;
    let aggregate = aggregate_effect(rows.iter().map(|row| &row.policy_snapshot), action);
    let mut contributions = Vec::new();
    let known = PROTECTION_ACTIONS.contains(&action);
    for row in rows {
        let effect = if known {
            effect_for_action(&row.policy_snapshot, action)
        } else {
            Effect::Deny
        };
        contributions.push(ProtectionContribution {
            request_id: row.id,
            protection_owner_id: row.protection_owner_id,
            owner_kind: row.owner_kind,
            owner_id: row.owner_id,
            protection_kind: row.protection_kind,
            reason: row.reason,
            effect: effect_label(effect).to_owned(),
        });
    }
    Ok(EffectiveActionDecision {
        resource_id,
        action: action.to_owned(),
        effect: effect_label(aggregate).to_owned(),
        contributions,
    })
}

fn effect_label(effect: Effect) -> &'static str {
    match effect {
        Effect::Allow => "allow",
        Effect::Warn => "warn",
        Effect::Deny => "deny",
    }
}

async fn authority(db: &impl ConnectionTrait) -> Result<String, DbErr> {
    let row: Option<Authority> = fetch_one(
        db,
        "SELECT authority FROM protection_migration_control WHERE singleton = true",
        vec![],
    )
    .await?;
    Ok(row
        .map(|value| value.authority)
        .unwrap_or_else(|| "legacy".into()))
}

async fn lock_resource(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
) -> Result<(), OperationsError> {
    let row: Option<ResourceRow> = fetch_one(
        db,
        "SELECT id FROM resources WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
        vec![tenant_id.into(), resource_id.into()],
    )
    .await?;
    if row.is_none() {
        return Err(OperationsError::NotFound);
    }
    Ok(())
}

async fn ensure_no_operation_lock(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
) -> Result<(), OperationsError> {
    let active: Option<LegacyRequestId> = fetch_one(
        db,
        "SELECT resource_id AS id FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 LIMIT 1",
        vec![tenant_id.into(), resource_id.into()],
    )
    .await?;
    if active.is_some() {
        return Err(OperationsError::Conflict(
            "an Operation or Job is currently operating on this Resource; Protection can start after it finishes",
        ));
    }
    Ok(())
}

async fn require_policy_action(
    db: &impl ConnectionTrait,
    context: &AuthContext,
    action: &str,
    resource_ids: &[Uuid],
) -> Result<(), OperationsError> {
    if resource_ids.is_empty() {
        return if auth::authorize(db, context, action, None).await? {
            Ok(())
        } else {
            Err(OperationsError::PermissionDenied)
        };
    }
    for resource_id in resource_ids {
        if !auth::authorize(db, context, action, Some(*resource_id)).await? {
            return Err(OperationsError::PermissionDenied);
        }
    }
    Ok(())
}

async fn require_work_plan_protection_policy(
    db: &impl ConnectionTrait,
    context: &AuthContext,
    work_plan_id: Uuid,
    protected_resource_ids: &[Uuid],
) -> Result<(), OperationsError> {
    #[derive(FromQueryResult)]
    struct TargetResource {
        resource_id: Uuid,
    }
    let targets: Vec<TargetResource> = fetch_all(
        db,
        "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
        vec![context.tenant_id.into(), work_plan_id.into()],
    )
    .await?;
    let target_ids = targets
        .into_iter()
        .map(|target| target.resource_id)
        .collect::<Vec<_>>();
    require_policy_action(db, context, "workplans:protection", &target_ids).await?;
    require_policy_action(db, context, "operations:protect", protected_resource_ids).await
}

pub async fn create_manual_protection(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    input: operations::CreateProtection,
) -> Result<ResourceProtection, OperationsError> {
    let input = operations::validate_protection(input)?;
    let tx = db.begin().await?;
    lock_resource(&tx, tenant_id, input.resource_id).await?;
    ensure_no_operation_lock(&tx, tenant_id, input.resource_id).await?;
    let request_id = Uuid::new_v4();
    let kind = input.protection_kind.trim().to_ascii_lowercase();
    let reason = input.reason.trim().to_owned();
    let details = input
        .details
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    if authority(&tx).await? == "legacy" {
        #[derive(FromQueryResult)]
        struct LegacyExpired {
            id: Uuid,
            expires_at: DateTime<Utc>,
        }
        let legacy_expired: Vec<LegacyExpired> = fetch_all(
            &tx,
            "UPDATE resource_protections SET release_kind='expired',released_at=expires_at \
             WHERE tenant_id=$1 AND resource_id=$2 AND released_at IS NULL \
               AND expires_at IS NOT NULL AND expires_at <= clock_timestamp() \
             RETURNING id,expires_at",
            vec![tenant_id.into(), input.resource_id.into()],
        )
        .await?;
        for expired in legacy_expired {
            auth::append_audit(
                &tx,tenant_id,None,Some(input.resource_id),"operations.resource_protection_expired",
                json!({"protection_id":expired.id,"owner_kind":"manual","expired_at":expired.expires_at}),
            ).await?;
        }
        execute(
            &tx,
            "INSERT INTO resource_protections \
             (id, tenant_id, resource_id, protection_kind, reason, details, started_by_principal_id, expires_at) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
            vec![request_id.into(), tenant_id.into(), input.resource_id.into(), kind.clone().into(), reason.clone().into(), details.clone().into(), principal_id.into(), input.expires_at.into()],
        ).await?;
    } else {
        let source_id = Uuid::new_v4();
        let owner_id = Uuid::new_v4();
        #[derive(FromQueryResult)]
        struct SourceTimestamp {
            created_at: DateTime<Utc>,
        }
        let source_timestamp: SourceTimestamp = fetch_one(
            &tx,
            "INSERT INTO manual_protection_sources (id,tenant_id,legacy_protection_id,created_by_principal_id,reason) VALUES ($1,$2,$3,$4,$5) RETURNING created_at",
            vec![source_id.into(),tenant_id.into(),request_id.into(),principal_id.into(),reason.clone().into()],
        )
        .await?
        .ok_or(OperationsError::NotFound)?;
        execute(
            &tx,
            "INSERT INTO protection_request_owners (id,tenant_id,protection_request_id,resource_id,owner_kind,manual_protection_source_id) VALUES ($1,$2,$3,$4,'manual',$5)",
            vec![owner_id.into(),tenant_id.into(),request_id.into(),input.resource_id.into(),source_id.into()],
        ).await?;
        execute(
            &tx,
            "INSERT INTO protection_requests (id,tenant_id,resource_id,protection_owner_id,protection_kind,policy_key,policy_version,policy_snapshot,reason,details,created_by_principal_id,created_at,activated_by_principal_id,activated_at,effective_from,expires_at,status) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$11,clock_timestamp(),clock_timestamp(),$13,'active')",
            vec![request_id.into(),tenant_id.into(),input.resource_id.into(),owner_id.into(),kind.clone().into(),DEFAULT_POLICY_KEY.into(),DEFAULT_POLICY_VERSION.into(),default_policy_snapshot().into(),reason.clone().into(),details.clone().into(),principal_id.into(),source_timestamp.created_at.into(),input.expires_at.into()],
        ).await?;
        execute(
            &tx,
            "INSERT INTO legacy_protection_request_mappings (tenant_id,legacy_protection_id,protection_request_id) VALUES ($1,$2,$2)",
            vec![tenant_id.into(),request_id.into()],
        ).await?;
    }
    auth::append_audit(
        &tx,
        tenant_id,
        Some(principal_id),
        Some(input.resource_id),
        "operations.resource_protected",
        json!({"protection_id":request_id,"kind":kind,"reason":reason,"owner_kind":"manual"}),
    )
    .await?;
    tx.commit().await?;
    get_protection(db, tenant_id, request_id)
        .await?
        .ok_or(OperationsError::NotFound)
}

pub async fn list_protections(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    include_released: bool,
    limit: u64,
) -> Result<Vec<ResourceProtection>, OperationsError> {
    let predicate = if include_released {
        ""
    } else {
        "AND r.status = 'active' AND r.effective_from <= clock_timestamp() AND (r.expires_at IS NULL OR r.expires_at > clock_timestamp())"
    };
    let sql = format!(
        "SELECT r.id,r.resource_id,r.protection_kind,r.reason,r.details, \
                r.created_by_principal_id AS started_by_principal_id,r.effective_from AS started_at,r.expires_at, \
                r.released_by_principal_id,r.released_at, \
                CASE WHEN r.status='expired' THEN 'expired' ELSE 'manual' END AS release_kind \
         FROM protection_requests r JOIN protection_request_owners o \
           ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id \
         WHERE r.tenant_id=$1 AND o.owner_kind='manual' {predicate} \
         ORDER BY r.created_at DESC,r.id DESC LIMIT $2"
    );
    fetch_all(
        db,
        &sql,
        vec![tenant_id.into(), (limit.min(500) as i64).into()],
    )
    .await
    .map_err(Into::into)
}

pub async fn get_protection(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    id: Uuid,
) -> Result<Option<ResourceProtection>, DbErr> {
    fetch_one(
        db,
        "SELECT r.id,r.resource_id,r.protection_kind,r.reason,r.details, \
                r.created_by_principal_id AS started_by_principal_id,r.effective_from AS started_at,r.expires_at, \
                r.released_by_principal_id,r.released_at, \
                CASE WHEN r.status='expired' THEN 'expired' ELSE 'manual' END AS release_kind \
         FROM protection_requests r WHERE r.tenant_id=$1 AND r.id=$2",
        vec![tenant_id.into(), id.into()],
    )
    .await
}

pub async fn release_manual_protection(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    protection_id: Uuid,
) -> Result<bool, OperationsError> {
    let current: Option<ManualOwner> = fetch_one(
        db,
        "SELECT r.resource_id,o.owner_kind,r.status \
         FROM protection_requests r JOIN protection_request_owners o \
           ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id \
         WHERE r.tenant_id=$1 AND r.id=$2",
        vec![tenant_id.into(), protection_id.into()],
    )
    .await?;
    let Some(current) = current else {
        return Err(OperationsError::NotFound);
    };
    if current.owner_kind != "manual" {
        return Err(OperationsError::Conflict(
            "only independently owned manual Protection Requests can be released through this API",
        ));
    }
    if current.status != "active" {
        return Ok(false);
    }
    let tx = db.begin().await?;
    lock_resource(&tx, tenant_id, current.resource_id).await?;
    if authority(&tx).await? == "legacy" {
        let updated = execute(
            &tx,
            "UPDATE resource_protections SET released_by_principal_id=$3,released_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND released_at IS NULL",
            vec![tenant_id.into(),protection_id.into(),principal_id.into()],
        ).await?;
        if updated.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok(false);
        }
    } else {
        let request: Option<ManualOwner> = fetch_one(
            &tx,
            "SELECT resource_id, 'manual'::text AS owner_kind, status FROM protection_requests WHERE tenant_id=$1 AND id=$2 AND status='active' FOR UPDATE",
            vec![tenant_id.into(),protection_id.into()],
        ).await?;
        if request.as_ref().is_none_or(|row| row.status != "active") {
            tx.rollback().await?;
            return Ok(false);
        }
        execute(
            &tx,
            "UPDATE protection_requests SET status='released',released_by_principal_id=$3,released_at=clock_timestamp(),release_kind='manual',release_reason='released through legacy Protection API',version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![tenant_id.into(),protection_id.into(),principal_id.into()],
        ).await?;
        execute(
            &tx,
            "UPDATE manual_protection_sources s SET closed_by_principal_id=r.released_by_principal_id,closed_at=r.released_at,close_reason=r.release_reason
             FROM protection_request_owners o JOIN protection_requests r
               ON r.tenant_id=o.tenant_id AND r.id=o.protection_request_id
             WHERE o.tenant_id=$1 AND o.protection_request_id=$2 AND o.owner_kind='manual'
               AND s.tenant_id=o.tenant_id AND s.id=o.manual_protection_source_id AND s.closed_at IS NULL
               AND NOT EXISTS (
                   SELECT 1 FROM protection_request_owners sibling_owner
                   JOIN protection_requests sibling_request ON sibling_request.tenant_id=sibling_owner.tenant_id AND sibling_request.id=sibling_owner.protection_request_id
                   WHERE sibling_owner.tenant_id=s.tenant_id AND sibling_owner.manual_protection_source_id=s.id
                     AND (sibling_request.status='pending_activation'
                          OR (sibling_request.status='active' AND (sibling_request.expires_at IS NULL OR sibling_request.expires_at > clock_timestamp())))
               )",
            vec![tenant_id.into(),protection_id.into()],
        ).await?;
    }
    auth::append_audit(
        &tx,
        tenant_id,
        Some(principal_id),
        Some(current.resource_id),
        "operations.resource_protection_released",
        json!({"protection_id":protection_id,"owner_kind":"manual"}),
    )
    .await?;
    tx.commit().await?;
    Ok(true)
}

pub async fn create_work_plan_request(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    input: CreateWorkPlanProtection,
) -> Result<ProtectionRequestSummary, OperationsError> {
    let kind = input.protection_kind.trim().to_ascii_lowercase();
    let reason = input.reason.trim().to_owned();
    let details = input
        .details
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    if !matches!(kind.as_str(), "human_work" | "maintenance")
        || reason.is_empty()
        || reason.len() > 500
        || details.as_ref().is_some_and(|v| v.len() > 4000)
    {
        return Err(OperationsError::Invalid(
            "invalid Protection kind, reason, or details",
        ));
    }
    if input.expires_at.is_some_and(|expiry| expiry <= Utc::now()) {
        return Err(OperationsError::Invalid("expires_at must be in the future"));
    }
    let tx = db.begin().await?;
    let work_plan: Option<LegacyRequestId> = fetch_one(
        &tx,
        "SELECT id FROM work_plans WHERE tenant_id=$1 AND id=$2 AND status IN ('draft','planned','in_progress','suspended') FOR UPDATE",
        vec![context.tenant_id.into(),work_plan_id.into()],
    ).await?;
    if work_plan.is_none_or(|row| row.id != work_plan_id) {
        return Err(OperationsError::NotFound);
    }
    let target: Option<ResourceRow> = fetch_one(
        &tx,
        "SELECT r.id FROM work_plan_resource_targets t JOIN resources r ON r.tenant_id=t.tenant_id AND r.id=t.resource_id WHERE t.tenant_id=$1 AND t.work_plan_id=$2 AND t.resource_id=$3 FOR UPDATE OF r",
        vec![context.tenant_id.into(),work_plan_id.into(),input.resource_id.into()],
    ).await?;
    if target.is_none() {
        return Err(OperationsError::Conflict(
            "Protection Resource must already be a target of this WorkPlan",
        ));
    }
    lock_resource(&tx, context.tenant_id, input.resource_id).await?;
    require_work_plan_protection_policy(&tx, context, work_plan_id, &[input.resource_id]).await?;
    ensure_no_operation_lock(&tx, context.tenant_id, input.resource_id).await?;
    let request_id = Uuid::new_v4();
    let owner_id = Uuid::new_v4();
    execute(&tx,"INSERT INTO protection_request_owners (id,tenant_id,protection_request_id,resource_id,owner_kind,work_plan_id) VALUES ($1,$2,$3,$4,'work_plan',$5)",vec![owner_id.into(),context.tenant_id.into(),request_id.into(),input.resource_id.into(),work_plan_id.into()]).await?;
    execute(&tx,"INSERT INTO protection_requests (id,tenant_id,resource_id,protection_owner_id,protection_kind,policy_key,policy_version,policy_snapshot,reason,details,created_by_principal_id,effective_from,expires_at,status) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,clock_timestamp(),$12,'pending_activation')",vec![request_id.into(),context.tenant_id.into(),input.resource_id.into(),owner_id.into(),kind.clone().into(),DEFAULT_POLICY_KEY.into(),DEFAULT_POLICY_VERSION.into(),default_policy_snapshot().into(),reason.clone().into(),details.into(),context.principal_id.into(),input.expires_at.into()]).await?;
    append_work_plan_event(&tx,context.tenant_id,work_plan_id,Some(context.principal_id),"protection_request_created",request_id,json!({"resource_id":input.resource_id,"status":"pending_activation","owner_kind":"work_plan"})).await?;
    auth::append_audit(
        &tx,
        context.tenant_id,
        Some(context.principal_id),
        Some(input.resource_id),
        "workplans.protection_request_created",
        json!({"work_plan_id":work_plan_id,"request_id":request_id,"owner_kind":"work_plan"}),
    )
    .await?;
    tx.commit().await?;
    get_request(db, context.tenant_id, request_id)
        .await?
        .ok_or(OperationsError::NotFound)
}

pub async fn activate_work_plan_request(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    request_id: Uuid,
) -> Result<ProtectionRequestSummary, OperationsError> {
    let tx = db.begin().await?;
    let wp:Option<LegacyRequestId>=fetch_one(&tx,"SELECT id FROM work_plans WHERE tenant_id=$1 AND id=$2 AND status IN ('planned','in_progress','suspended') FOR UPDATE",vec![context.tenant_id.into(),work_plan_id.into()]).await?;
    if wp.is_none_or(|row| row.id != work_plan_id) {
        return Err(OperationsError::Conflict(
            "WorkPlan must be Planned, In Progress, or Suspended to activate Protection",
        ));
    }
    let resource:Option<ResourceRow>=fetch_one(&tx,"SELECT resource_id AS id FROM protection_request_owners WHERE tenant_id=$1 AND protection_request_id=$2 AND owner_kind='work_plan' AND work_plan_id=$3",vec![context.tenant_id.into(),request_id.into(),work_plan_id.into()]).await?;
    let Some(resource) = resource else {
        return Err(OperationsError::NotFound);
    };
    lock_resource(&tx, context.tenant_id, resource.id).await?;
    require_work_plan_protection_policy(&tx, context, work_plan_id, &[resource.id]).await?;
    if authority(&tx).await? != "requests" {
        return Err(OperationsError::Conflict(
            "Protection Request authority has not been enabled",
        ));
    }
    ensure_no_operation_lock(&tx, context.tenant_id, resource.id).await?;
    let updated=execute(&tx,"UPDATE protection_requests SET status='active',activated_by_principal_id=$3,activated_at=clock_timestamp(),version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='pending_activation' AND policy_key=$4 AND policy_version=$5 AND (expires_at IS NULL OR expires_at > clock_timestamp())",vec![context.tenant_id.into(),request_id.into(),context.principal_id.into(),DEFAULT_POLICY_KEY.into(),DEFAULT_POLICY_VERSION.into()]).await?;
    if updated.rows_affected() != 1 {
        return Err(OperationsError::Conflict(
            "Protection Request is not pending or uses an outdated policy snapshot; create a replacement Request",
        ));
    }
    append_work_plan_event(
        &tx,
        context.tenant_id,
        work_plan_id,
        Some(context.principal_id),
        "protection_request_activated",
        request_id,
        json!({"resource_id":resource.id}),
    )
    .await?;
    auth::append_audit(
        &tx,
        context.tenant_id,
        Some(context.principal_id),
        Some(resource.id),
        "workplans.protection_request_activated",
        json!({"work_plan_id":work_plan_id,"request_id":request_id}),
    )
    .await?;
    tx.commit().await?;
    get_request(db, context.tenant_id, request_id)
        .await?
        .ok_or(OperationsError::NotFound)
}

pub async fn release_work_plan_request(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    request_id: Uuid,
    reason: String,
) -> Result<bool, OperationsError> {
    let reason = reason.trim().to_owned();
    if reason.is_empty() || reason.len() > 2000 {
        return Err(OperationsError::Invalid(
            "release reason is required (up to 2000 characters)",
        ));
    }
    let tx = db.begin().await?;
    let wp: Option<LegacyRequestId> = fetch_one(
        &tx,
        "SELECT id FROM work_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![context.tenant_id.into(), work_plan_id.into()],
    )
    .await?;
    if wp.is_none_or(|row| row.id != work_plan_id) {
        return Err(OperationsError::NotFound);
    }
    let resource:Option<ResourceRow>=fetch_one(&tx,"SELECT resource_id AS id FROM protection_request_owners WHERE tenant_id=$1 AND protection_request_id=$2 AND owner_kind='work_plan' AND work_plan_id=$3",vec![context.tenant_id.into(),request_id.into(),work_plan_id.into()]).await?;
    let Some(resource) = resource else {
        return Err(OperationsError::NotFound);
    };
    lock_resource(&tx, context.tenant_id, resource.id).await?;
    require_work_plan_protection_policy(&tx, context, work_plan_id, &[resource.id]).await?;
    let updated=execute(&tx,"UPDATE protection_requests SET status='released',released_by_principal_id=$3,released_at=clock_timestamp(),release_kind='manual',release_reason=$4,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status IN ('active','pending_activation')",vec![context.tenant_id.into(),request_id.into(),context.principal_id.into(),reason.clone().into()]).await?;
    if updated.rows_affected() == 0 {
        tx.rollback().await?;
        return Ok(false);
    }
    execute(&tx,"INSERT INTO protection_request_close_outs (tenant_id,work_plan_id,protection_owner_id,protection_request_id,decision,decided_by_principal_id,reason) SELECT $1,$2,o.id,r.id,'release',$3,$4 FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id WHERE r.tenant_id=$1 AND r.id=$5",vec![context.tenant_id.into(),work_plan_id.into(),context.principal_id.into(),reason.clone().into(),request_id.into()]).await?;
    append_work_plan_event(
        &tx,
        context.tenant_id,
        work_plan_id,
        Some(context.principal_id),
        "protection_request_released",
        request_id,
        json!({"resource_id":resource.id,"reason":reason}),
    )
    .await?;
    auth::append_audit(
        &tx,
        context.tenant_id,
        Some(context.principal_id),
        Some(resource.id),
        "workplans.protection_request_released",
        json!({"work_plan_id":work_plan_id,"request_id":request_id,"reason":reason}),
    )
    .await?;
    tx.commit().await?;
    Ok(true)
}

pub async fn close_out_work_plan_requests(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    input: CloseOutWorkPlanProtections,
) -> Result<usize, OperationsError> {
    let reason = input.reason.trim().to_owned();
    if reason.is_empty()
        || reason.len() > 2000
        || input.requests.is_empty()
        || input.requests.len() > 100
    {
        return Err(OperationsError::Invalid(
            "close-out requires 1..100 requests and a reason (up to 2000 characters)",
        ));
    }
    let mut decisions = input.requests;
    decisions.sort_by_key(|decision| decision.request_id);
    if decisions
        .windows(2)
        .any(|pair| pair[0].request_id == pair[1].request_id)
    {
        return Err(OperationsError::Invalid(
            "each Protection Request may appear only once in close-out",
        ));
    }
    if decisions
        .iter()
        .any(|decision| !matches!(decision.decision.as_str(), "release" | "retain"))
    {
        return Err(OperationsError::Invalid(
            "close-out decision must be release or retain",
        ));
    }
    let tx = db.begin().await?;
    let wp: Option<LegacyRequestId> = fetch_one(
        &tx,
        "SELECT id FROM work_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![context.tenant_id.into(), work_plan_id.into()],
    )
    .await?;
    if wp.is_none_or(|row| row.id != work_plan_id) {
        return Err(OperationsError::NotFound);
    }
    #[derive(FromQueryResult)]
    struct CloseOutRow {
        request_id: Uuid,
        resource_id: Uuid,
        status: String,
    }
    let rows:Vec<CloseOutRow>=fetch_all(&tx,"SELECT r.id AS request_id,r.resource_id,r.status FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id WHERE r.tenant_id=$1 AND o.owner_kind='work_plan' AND o.work_plan_id=$2 AND r.status IN ('pending_activation','active','expired') AND NOT EXISTS (SELECT 1 FROM protection_request_close_outs c WHERE c.tenant_id=r.tenant_id AND c.protection_request_id=r.id AND c.decision='release') ORDER BY r.resource_id,r.id",vec![context.tenant_id.into(),work_plan_id.into()]).await?;
    let mut ids = rows.iter().map(|row| row.request_id).collect::<Vec<_>>();
    ids.sort();
    let requested = decisions
        .iter()
        .map(|decision| decision.request_id)
        .collect::<Vec<_>>();
    let mut expected = ids;
    expected.sort();
    if requested != expected {
        return Err(OperationsError::Conflict(
            "close-out must decide every unresolved Protection Request owned by this WorkPlan exactly once",
        ));
    }
    let mut resource_ids = rows.iter().map(|row| row.resource_id).collect::<Vec<_>>();
    resource_ids.sort();
    resource_ids.dedup();
    for resource_id in &resource_ids {
        lock_resource(&tx, context.tenant_id, *resource_id).await?;
    }
    require_work_plan_protection_policy(&tx, context, work_plan_id, &resource_ids).await?;
    let by_id = rows
        .iter()
        .map(|row| (row.request_id, row))
        .collect::<std::collections::HashMap<_, _>>();
    for decision in decisions {
        let row = by_id
            .get(&decision.request_id)
            .ok_or(OperationsError::NotFound)?;
        if decision.decision == "retain" && row.status == "pending_activation" {
            return Err(OperationsError::Conflict(
                "a pending Protection Request must be activated or released before it can be retained",
            ));
        }
        if decision.decision == "release"
            && matches!(row.status.as_str(), "active" | "pending_activation")
        {
            execute(&tx,"UPDATE protection_requests SET status='released',released_by_principal_id=$3,released_at=clock_timestamp(),release_kind='manual',release_reason=$4,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),decision.request_id.into(),context.principal_id.into(),reason.clone().into()]).await?;
        }
        execute(&tx,"INSERT INTO protection_request_close_outs (tenant_id,work_plan_id,protection_owner_id,protection_request_id,decision,decided_by_principal_id,reason) SELECT $1,$2,o.id,r.id,$3,$4,$5 FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id WHERE r.tenant_id=$1 AND r.id=$6",vec![context.tenant_id.into(),work_plan_id.into(),decision.decision.clone().into(),context.principal_id.into(),reason.clone().into(),decision.request_id.into()]).await?;
        append_work_plan_event(
            &tx,
            context.tenant_id,
            work_plan_id,
            Some(context.principal_id),
            if decision.decision == "release" && row.status != "expired" {
                "protection_request_released"
            } else if decision.decision == "release" {
                "protection_request_close_out_released"
            } else {
                "protection_request_retained"
            },
            decision.request_id,
            json!({"reason":reason,"decision":decision.decision}),
        )
        .await?;
        auth::append_audit(&tx,context.tenant_id,Some(context.principal_id),Some(row.resource_id),"workplans.protection_request_closed_out",json!({"work_plan_id":work_plan_id,"request_id":decision.request_id,"decision":decision.decision,"reason":reason})).await?;
    }
    tx.commit().await?;
    Ok(requested.len())
}

/// Starts a small PostgreSQL-time expiry sweeper. Effective reads already
/// ignore expired Requests immediately; this worker only closes lifecycle
/// history and appends Audit / WorkPlan events.
pub fn start_expiry_sweeper(db: DatabaseConnection) {
    tokio::spawn(async move {
        let mut timer = tokio::time::interval(std::time::Duration::from_secs(30));
        loop {
            timer.tick().await;
            match expire_due_requests(&db).await {
                Ok(0) => {}
                Ok(count) => tracing::info!(count, "expired Protection Requests"),
                Err(error) => tracing::error!(%error, "Protection expiry sweep failed"),
            }
        }
    });
}

pub async fn expire_due_requests(db: &DatabaseConnection) -> Result<usize, OperationsError> {
    let tx = db.begin().await?;
    let due: Vec<DueProtection> = fetch_all(
        &tx,
        "SELECT r.id AS request_id,r.tenant_id,r.resource_id,o.work_plan_id,o.maintenance_owner_root_id \
         FROM protection_requests r JOIN protection_request_owners o \
           ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id \
         WHERE r.status IN ('active','pending_activation') AND r.expires_at IS NOT NULL \
           AND r.expires_at <= clock_timestamp() \
         ORDER BY r.tenant_id,o.work_plan_id NULLS LAST,o.maintenance_owner_root_id NULLS LAST,r.resource_id,r.id \
         LIMIT 500",
        vec![],
    ).await?;
    if due.is_empty() {
        tx.commit().await?;
        return Ok(0);
    }

    // Global order: WorkPlan -> Maintenance root -> Resource -> Request.
    let mut work_plans = due
        .iter()
        .filter_map(|row| row.work_plan_id.map(|id| (row.tenant_id, id)))
        .collect::<Vec<_>>();
    work_plans.sort();
    work_plans.dedup();
    for (tenant_id, work_plan_id) in work_plans {
        let locked: Option<LegacyRequestId> = fetch_one(
            &tx,
            "SELECT id FROM work_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![tenant_id.into(), work_plan_id.into()],
        )
        .await?;
        if locked.is_none() {
            return Err(OperationsError::NotFound);
        }
    }
    let mut maintenance_roots = due
        .iter()
        .filter_map(|row| row.maintenance_owner_root_id.map(|id| (row.tenant_id, id)))
        .collect::<Vec<_>>();
    maintenance_roots.sort();
    maintenance_roots.dedup();
    for (tenant_id, owner_root_id) in maintenance_roots {
        let locked: Option<ResourceRow> = fetch_one(
            &tx,
            "SELECT id FROM maintenance_owner_roots WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![tenant_id.into(), owner_root_id.into()],
        )
        .await?;
        if locked.is_none() {
            return Err(OperationsError::NotFound);
        }
    }

    let mut resources = due
        .iter()
        .map(|row| (row.tenant_id, row.resource_id))
        .collect::<Vec<_>>();
    resources.sort();
    resources.dedup();
    for (tenant_id, resource_id) in resources {
        lock_resource(&tx, tenant_id, resource_id).await?;
    }

    let mut expired_count = 0usize;
    for due_request in due {
        let expired: Option<ExpiredProtection> = fetch_one(
            &tx,
            r#"
            WITH expired AS (
                UPDATE protection_requests
                SET status='expired',
                    released_at=expires_at,
                    release_kind='expired',
                    release_reason='expired by legacy expiry',
                    version=version+1,
                    updated_at=clock_timestamp()
                WHERE tenant_id=$1 AND id=$2
                  AND status IN ('active','pending_activation')
                  AND expires_at IS NOT NULL AND expires_at <= clock_timestamp()
                RETURNING id,tenant_id,resource_id,released_at
            )
            SELECT e.id,e.tenant_id,e.resource_id,o.owner_kind,o.work_plan_id,
                   o.manual_protection_source_id,e.released_at
            FROM expired e
            JOIN protection_request_owners o
              ON o.tenant_id=e.tenant_id AND o.protection_request_id=e.id
            "#,
            vec![due_request.tenant_id.into(), due_request.request_id.into()],
        )
        .await?;
        let Some(request) = expired else {
            continue;
        };
        expired_count += 1;
        if let Some(source_id) = request.manual_protection_source_id {
            execute(
                &tx,
                "UPDATE manual_protection_sources SET closed_at=$3,close_reason='expired by legacy expiry' \
                 WHERE tenant_id=$1 AND id=$2 AND closed_at IS NULL
                   AND NOT EXISTS (
                       SELECT 1 FROM protection_request_owners sibling_owner
                       JOIN protection_requests sibling_request ON sibling_request.tenant_id=sibling_owner.tenant_id AND sibling_request.id=sibling_owner.protection_request_id
                       WHERE sibling_owner.tenant_id=$1 AND sibling_owner.manual_protection_source_id=$2
                         AND (sibling_request.status='pending_activation'
                              OR (sibling_request.status='active' AND (sibling_request.expires_at IS NULL OR sibling_request.expires_at > clock_timestamp())))
                   )",
                vec![request.tenant_id.into(),source_id.into(),request.released_at.into()],
            ).await?;
        }
        if let Some(work_plan_id) = request.work_plan_id {
            append_work_plan_event(
                &tx,
                request.tenant_id,
                work_plan_id,
                None,
                "protection_request_expired",
                request.id,
                json!({"resource_id":request.resource_id,"expired_at":request.released_at}),
            )
            .await?;
        }
        let event_type = match request.owner_kind.as_str() {
            "work_plan" => "workplans.protection_request_expired",
            "maintenance" => "maintenance.protection_request_expired",
            _ => "operations.resource_protection_expired",
        };
        auth::append_audit(
            &tx,request.tenant_id,None,Some(request.resource_id),event_type,
            json!({"request_id":request.id,"owner_kind":request.owner_kind,"expired_at":request.released_at}),
        ).await?;
    }
    tx.commit().await?;
    Ok(expired_count)
}

async fn get_request(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    request_id: Uuid,
) -> Result<Option<ProtectionRequestSummary>, DbErr> {
    fetch_one(db,"SELECT r.id,r.resource_id,r.protection_owner_id,o.owner_kind,o.work_plan_id AS owner_work_plan_id,r.protection_kind,r.policy_key,r.policy_version,r.reason,r.details,r.status,r.created_by_principal_id,r.created_at,r.effective_from,r.expires_at,r.released_by_principal_id,r.released_at,r.release_reason,r.version FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id WHERE r.tenant_id=$1 AND r.id=$2",vec![tenant_id.into(),request_id.into()]).await
}

pub async fn get_work_plan_request(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    request_id: Uuid,
) -> Result<Option<ProtectionRequestSummary>, DbErr> {
    fetch_one(db,"SELECT r.id,r.resource_id,r.protection_owner_id,o.owner_kind,o.work_plan_id AS owner_work_plan_id,r.protection_kind,r.policy_key,r.policy_version,r.reason,r.details,r.status,r.created_by_principal_id,r.created_at,r.effective_from,r.expires_at,r.released_by_principal_id,r.released_at,r.release_reason,r.version FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id WHERE r.tenant_id=$1 AND o.owner_kind='work_plan' AND o.work_plan_id=$2 AND r.id=$3",vec![tenant_id.into(),work_plan_id.into(),request_id.into()]).await
}

pub async fn list_work_plan_protection_resource_ids(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
) -> Result<Vec<Uuid>, DbErr> {
    #[derive(FromQueryResult)]
    struct TargetId {
        resource_id: Uuid,
    }
    let rows: Vec<TargetId> = fetch_all(
        db,
        "SELECT DISTINCT r.resource_id FROM protection_requests r \
         JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id \
         WHERE r.tenant_id=$1 AND o.owner_kind='work_plan' AND o.work_plan_id=$2 \
           AND r.status IN ('pending_activation','active','expired') \
           AND NOT EXISTS (SELECT 1 FROM protection_request_close_outs c \
                           WHERE c.tenant_id=r.tenant_id AND c.protection_request_id=r.id \
                             AND c.decision='release') \
         ORDER BY r.resource_id",
        vec![tenant_id.into(), work_plan_id.into()],
    ).await?;
    Ok(rows.into_iter().map(|row| row.resource_id).collect())
}

pub async fn list_work_plan_requests(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
) -> Result<Vec<ProtectionRequestSummary>, DbErr> {
    fetch_all(db,"SELECT r.id,r.resource_id,r.protection_owner_id,o.owner_kind,o.work_plan_id AS owner_work_plan_id,r.protection_kind,r.policy_key,r.policy_version,r.reason,r.details,r.status,r.created_by_principal_id,r.created_at,r.effective_from,r.expires_at,r.released_by_principal_id,r.released_at,r.release_reason,r.version FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id WHERE r.tenant_id=$1 AND o.owner_kind='work_plan' AND o.work_plan_id=$2 ORDER BY r.created_at,r.id",vec![tenant_id.into(),work_plan_id.into()]).await
}

async fn append_work_plan_event(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    actor: Option<Uuid>,
    event_type: &str,
    object_id: Uuid,
    metadata: JsonValue,
) -> Result<(), DbErr> {
    execute(db,"INSERT INTO work_plan_events (tenant_id,work_plan_id,actor_principal_id,event_type,object_kind,object_id,metadata) VALUES ($1,$2,$3,$4,'protection_request',$5,$6)",vec![tenant_id.into(),work_plan_id.into(),actor.into(),event_type.to_owned().into(),object_id.into(),metadata.into()]).await?;
    Ok(())
}

async fn fetch_one<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Option<T>, DbErr> {
    T::find_by_statement(Statement::from_sql_and_values(
        db.get_database_backend(),
        sql,
        values,
    ))
    .one(db)
    .await
}
async fn fetch_all<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Vec<T>, DbErr> {
    T::find_by_statement(Statement::from_sql_and_values(
        db.get_database_backend(),
        sql,
        values,
    ))
    .all(db)
    .await
}
async fn execute(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<sea_orm::ExecResult, DbErr> {
    db.execute_raw(Statement::from_sql_and_values(
        db.get_database_backend(),
        sql,
        values,
    ))
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn default_policy_is_closed_vocabulary_and_has_expected_effects() {
        let snapshot = default_policy_snapshot();
        assert_eq!(
            snapshot.as_object().unwrap().len(),
            PROTECTION_ACTIONS.len() - 1
        );
        assert!(
            PROTECTION_ACTIONS
                .iter()
                .filter(|action| **action != "maintenance:execute")
                .all(|action| snapshot.get(action).is_some())
        );
        assert_eq!(
            Effect::parse(
                snapshot
                    .get("maintenance:execute")
                    .and_then(JsonValue::as_str)
            ),
            Effect::Deny,
            "only a Maintenance-owned Request explicitly opts into maintenance:execute"
        );
        assert_eq!(
            Effect::parse(
                maintenance_policy_snapshot()
                    .get("maintenance:execute")
                    .and_then(JsonValue::as_str)
            ),
            Effect::Allow
        );
        assert_eq!(
            Effect::parse(snapshot.get("operations:apply").and_then(JsonValue::as_str)),
            Effect::Deny
        );
        assert_eq!(
            Effect::parse(
                snapshot
                    .get("operations:resolve")
                    .and_then(JsonValue::as_str)
            ),
            Effect::Deny,
            "human recovery must remain explicitly denied by default"
        );
        assert_eq!(
            Effect::parse(
                snapshot
                    .get("desired_state:update")
                    .and_then(JsonValue::as_str)
            ),
            Effect::Warn
        );
        assert_eq!(
            Effect::parse(
                snapshot
                    .get("operations:approve")
                    .and_then(JsonValue::as_str)
            ),
            Effect::Allow
        );
    }
    #[test]
    fn effect_order_is_deny_over_warn_over_allow_and_missing_fails_closed() {
        assert_eq!(Effect::Allow.max(Effect::Warn), Effect::Warn);
        assert_eq!(Effect::Warn.max(Effect::Deny), Effect::Deny);
        assert_eq!(Effect::Deny.max(Effect::Allow), Effect::Deny);
        assert_eq!(Effect::parse(None), Effect::Deny);
        assert_eq!(Effect::parse(Some("unexpected")), Effect::Deny);
    }

    #[test]
    fn effective_action_aggregation_is_per_action_and_deny_monotonic() {
        let first = json!({ "operations:apply": "allow", "desired_state:update": "warn" });
        let second = json!({ "operations:apply": "deny", "desired_state:update": "allow" });
        assert_eq!(
            aggregate_effect([&first, &second], "operations:apply"),
            Effect::Deny
        );
        assert_eq!(
            aggregate_effect([&first, &second], "desired_state:update"),
            Effect::Warn
        );
        assert_eq!(
            aggregate_effect([&first], "operations:apply"),
            Effect::Allow
        );
        assert_eq!(effect_for_action(&first, "unknown:action"), Effect::Deny);
        assert_eq!(
            effect_for_action(&json!({}), "operations:apply"),
            Effect::Deny
        );
        assert_eq!(
            aggregate_effect(std::iter::empty::<&JsonValue>(), "future:action"),
            Effect::Deny,
            "unknown actions stay denied even when no Request currently contributes"
        );
        assert_eq!(
            aggregate_effect(std::iter::empty::<&JsonValue>(), "operations:apply"),
            Effect::Allow,
            "a known action is allowed when no Request applies"
        );
    }
}
