//! Shared Effective Protection evaluator and expiry maintenance.
//!
//! All decisions read the same PostgreSQL projection used by the database
//! compatibility guards. Resource locks are acquired by the calling domain
//! transaction before a mutation or an authoritative Operations decision.

use std::time::Duration;

use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbErr, FromQueryResult, Statement, TransactionTrait, Value,
};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use tokio::task::JoinHandle;
use tracing::warn;
use uuid::Uuid;

use crate::auth;

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct ProtectionRequest {
    pub id: Uuid,
    pub resource_id: Uuid,
    pub protection_kind: String,
    pub owner_kind: String,
    pub reason: String,
    pub details: Option<String>,
    pub created_by_principal_id: Uuid,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub effective_from: chrono::DateTime<chrono::Utc>,
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
    pub status: String,
    pub released_by_principal_id: Option<Uuid>,
    pub released_at: Option<chrono::DateTime<chrono::Utc>>,
    pub release_reason: Option<String>,
    pub policy_key: String,
    pub policy_version: i32,
    pub version: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize, FromQueryResult)]
pub struct ProtectionContributor {
    pub request_id: Uuid,
    pub owner_kind: String,
    pub effect: String,
    pub protection_kind: String,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct EffectiveProtectionDecision {
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub action: String,
    pub effect: String,
    pub contributors: Vec<ProtectionContributor>,
}

fn statement(db: &impl ConnectionTrait, sql: &str, values: Vec<Value>) -> Statement {
    Statement::from_sql_and_values(db.get_database_backend(), sql, values)
}

async fn fetch_one<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Option<T>, DbErr> {
    db.query_one_raw(statement(db, sql, values))
        .await?
        .as_ref()
        .map(|row| T::from_query_result(row, ""))
        .transpose()
}

async fn fetch_all<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Vec<T>, DbErr> {
    db.query_all_raw(statement(db, sql, values))
        .await?
        .iter()
        .map(|row| T::from_query_result(row, ""))
        .collect()
}

pub async fn evaluate(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
    action: &str,
) -> Result<EffectiveProtectionDecision, DbErr> {
    #[derive(FromQueryResult)]
    struct EffectRow {
        effect: String,
        contributors: JsonValue,
    }

    let row = fetch_one::<EffectRow>(
        db,
        "SELECT protection_effective_decision($1, $2, $3) AS effect, \
                COALESCE(( \
                    SELECT jsonb_agg(jsonb_build_object( \
                        'request_id', r.id, 'owner_kind', o.owner_kind, \
                        'effect', CASE \
                            WHEN COALESCE(r.policy_snapshot -> 'actions' ->> $3, r.policy_snapshot ->> $3, 'deny') IN ('allow', 'warn', 'deny') \
                                THEN COALESCE(r.policy_snapshot -> 'actions' ->> $3, r.policy_snapshot ->> $3, 'deny') \
                            ELSE 'deny' END, \
                        'protection_kind', r.protection_kind, 'reason', r.reason \
                    ) ORDER BY r.created_at, r.id) \
                    FROM protection_requests r \
                    JOIN protection_request_owners o ON o.tenant_id = r.tenant_id AND o.id = r.protection_owner_id \
                    WHERE r.tenant_id = $1 AND r.resource_id = $2 AND r.status = 'active' \
                      AND r.effective_from <= clock_timestamp() \
                      AND (r.expires_at IS NULL OR r.expires_at > clock_timestamp()) \
                      AND CASE \
                          WHEN COALESCE(r.policy_snapshot -> 'actions' ->> $3, r.policy_snapshot ->> $3, 'deny') IN ('allow', 'warn', 'deny') \
                              THEN COALESCE(r.policy_snapshot -> 'actions' ->> $3, r.policy_snapshot ->> $3, 'deny') \
                          ELSE 'deny' END IN ('deny', 'warn') \
                ), '[]'::jsonb) AS contributors",
        vec![
            tenant_id.into(),
            resource_id.into(),
            action.to_owned().into(),
        ],
    )
    .await?
    .ok_or_else(|| DbErr::Custom("Protection evaluator returned no result".into()))?;
    let contributors = serde_json::from_value(row.contributors)
        .map_err(|error| DbErr::Custom(format!("invalid Protection contributors: {error}")))?;

    Ok(EffectiveProtectionDecision {
        tenant_id,
        resource_id,
        action: action.to_owned(),
        effect: row.effect,
        contributors,
    })
}

pub async fn get_request(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    request_id: Uuid,
) -> Result<Option<ProtectionRequest>, DbErr> {
    fetch_one(
        db,
        "SELECT r.id, r.resource_id, r.protection_kind, o.owner_kind, r.reason, r.details, \
                r.created_by_principal_id, r.created_at, r.effective_from, r.expires_at, r.status, \
                r.released_by_principal_id, r.released_at, r.release_reason, \
                r.policy_key, r.policy_version, r.version \
         FROM protection_requests r \
         JOIN protection_request_owners o ON o.tenant_id = r.tenant_id AND o.id = r.protection_owner_id \
         WHERE r.tenant_id = $1 AND r.id = $2",
        vec![tenant_id.into(), request_id.into()],
    )
    .await
}

pub async fn list_requests_for_work_plan(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
) -> Result<Vec<ProtectionRequest>, DbErr> {
    fetch_all(
        db,
        "SELECT r.id, r.resource_id, r.protection_kind, o.owner_kind, r.reason, r.details, \
                r.created_by_principal_id, r.created_at, r.effective_from, r.expires_at, r.status, \
                r.released_by_principal_id, r.released_at, r.release_reason, \
                r.policy_key, r.policy_version, r.version \
         FROM protection_requests r \
         JOIN protection_request_owners o ON o.tenant_id = r.tenant_id AND o.id = r.protection_owner_id \
         WHERE r.tenant_id = $1 AND o.owner_kind = 'work_plan' AND o.work_plan_id = $2 \
         ORDER BY r.created_at, r.id",
        vec![tenant_id.into(), work_plan_id.into()],
    )
    .await
}

/// Expire due requests for the specified Resources. The caller must already
/// hold their Resource row locks. Audit and state changes share its transaction.
pub async fn expire_due_for_resources(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_ids: &[Uuid],
) -> Result<u64, DbErr> {
    let mut expired_count = 0;
    for resource_id in resource_ids {
        let expired: Vec<ExpiredRequest> = fetch_all(
            db,
            "SELECT r.id, o.owner_kind, o.work_plan_id \
             FROM protection_requests r \
             JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id \
             WHERE r.tenant_id = $1 AND r.resource_id = $2 \
               AND r.status IN ('pending_activation', 'active') \
               AND r.expires_at IS NOT NULL AND r.expires_at <= clock_timestamp() \
             ORDER BY r.id FOR UPDATE OF r",
            vec![tenant_id.into(), (*resource_id).into()],
        )
        .await?;
        for item in expired {
            let changed = db
                .execute_raw(statement(
                    db,
                    "UPDATE protection_requests SET status = 'expired', released_at = expires_at, \
                         release_reason = 'expired', version = version + 1, updated_at = clock_timestamp() \
                     WHERE tenant_id = $1 AND id = $2 \
                       AND status IN ('pending_activation', 'active') \
                       AND expires_at IS NOT NULL AND expires_at <= clock_timestamp()",
                    vec![tenant_id.into(), item.id.into()],
                ))
                .await?;
            if changed.rows_affected() == 1 {
                // Keep the legacy Core projection conservative and current.
                // Its trigger recognizes this mapping and closes the source;
                // it cannot weaken the canonical Request.
                db.execute_raw(statement(
                    db,
                    "UPDATE resource_protections SET release_kind='expired', released_at=expires_at \
                     WHERE tenant_id=$1 AND id=$2 AND released_at IS NULL \
                       AND expires_at IS NOT NULL AND expires_at <= clock_timestamp()",
                    vec![tenant_id.into(), item.id.into()],
                ))
                .await?;
                if item.owner_kind == "work_plan" {
                    if let Some(work_plan_id) = item.work_plan_id {
                        db.execute_raw(statement(
                            db,
                            "INSERT INTO work_plan_events (tenant_id,work_plan_id,actor_principal_id,event_type,object_kind,object_id,metadata) \
                             VALUES ($1,$2,NULL,'protection_request_expired','protection_request',$3, \
                                     jsonb_build_object('resource_id',$4::uuid,'reason','expired'))",
                            vec![tenant_id.into(), work_plan_id.into(), item.id.into(), (*resource_id).into()],
                        ))
                        .await?;
                    }
                }
                auth::append_audit(
                    db,
                    tenant_id,
                    None,
                    Some(*resource_id),
                    "operations.protection_request_expired",
                    serde_json::json!({ "request_id": item.id, "resource_id": resource_id }),
                )
                .await?;
                expired_count += 1;
            }
        }
    }
    Ok(expired_count)
}

#[derive(FromQueryResult)]
struct ExpiredRequest {
    id: Uuid,
    owner_kind: String,
    work_plan_id: Option<Uuid>,
}

/// Run the expiry sweeper on every Core instance. Resource locks and
/// idempotent status predicates make concurrent sweepers safe.
pub fn start_expiry_sweeper(db: DatabaseConnection) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        loop {
            interval.tick().await;
            if let Err(error) = sweep_expired_requests(&db).await {
                warn!(%error, "Protection expiry sweep failed; Apply continues to evaluate expiry using PostgreSQL time");
            }
        }
    })
}

async fn sweep_expired_requests(db: &DatabaseConnection) -> Result<(), DbErr> {
    #[derive(FromQueryResult)]
    struct DueResource {
        tenant_id: Uuid,
        resource_id: Uuid,
    }

    let due: Vec<DueResource> = fetch_all(
        db,
        "SELECT DISTINCT tenant_id, resource_id FROM protection_requests \
         WHERE status IN ('pending_activation', 'active') \
           AND expires_at IS NOT NULL AND expires_at <= clock_timestamp() \
         ORDER BY tenant_id, resource_id",
        vec![],
    )
    .await?;
    for item in due {
        let tx = db.begin().await?;
        let resource = fetch_one::<ResourceRow>(
            &tx,
            "SELECT id FROM resources WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
            vec![item.tenant_id.into(), item.resource_id.into()],
        )
        .await?;
        if resource.is_some() {
            expire_due_for_resources(&tx, item.tenant_id, &[item.resource_id]).await?;
        }
        tx.commit().await?;
    }
    Ok(())
}

#[derive(FromQueryResult)]
struct ResourceRow {
    #[allow(dead_code)]
    id: Uuid,
}

/// Convert an evaluator result into a human-readable Operations guard detail.
pub fn denial_summary(decision: &EffectiveProtectionDecision) -> String {
    decision
        .contributors
        .iter()
        .filter(|item| item.effect == "deny")
        .map(|item| format!("{}: {}", item.protection_kind, item.reason))
        .collect::<Vec<_>>()
        .join("; ")
}
