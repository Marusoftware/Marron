//! Fenced, database-coordinated intake for durable Device Plan Requests.
//!
//! This Worker is intentionally bounded to creating or linking a Reconciliation.
//! It does not create an Operation Plan, WorkPlan Task, Job, or Agent command.

use std::{fmt, time::Duration};

use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DbErr, EntityTrait, FromQueryResult,
    QueryFilter, QueryOrder, QuerySelect, Statement, TransactionTrait,
};
use tokio::{sync::watch, time::sleep};
use uuid::Uuid;

use crate::{
    entities::{device_plan_request, resource, resource_reconciliation},
    reconciliation::{ReconciliationError, create_from_device_plan_request_in},
};

const ACTIVE_RECONCILIATION_STATES: &[&str] = &[
    "pending",
    "processing",
    "plan_ready",
    "awaiting_approval",
    "ready_to_execute",
    "executing",
    "verification_pending",
    "indeterminate",
];

#[derive(Clone, Debug)]
pub struct ReconciliationWorkerConfig {
    pub poll_interval: Duration,
    pub lease_duration: Duration,
}

impl Default for ReconciliationWorkerConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(2),
            lease_duration: Duration::from_secs(30),
        }
    }
}

impl ReconciliationWorkerConfig {
    fn validate(&self) -> Result<(), &'static str> {
        if self.poll_interval < Duration::from_millis(50)
            || self.poll_interval > Duration::from_secs(60)
        {
            return Err("poll_interval must be between 50ms and 60s");
        }
        if self.lease_duration < Duration::from_secs(1)
            || self.lease_duration > Duration::from_secs(60 * 60)
        {
            return Err("lease_duration must be between 1s and 1h");
        }
        Ok(())
    }
}

#[derive(Debug)]
pub enum ReconciliationWorkerError {
    InvalidConfig(&'static str),
    Database(DbErr),
}

impl fmt::Display for ReconciliationWorkerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => formatter.write_str(message),
            Self::Database(_) => {
                formatter.write_str("Reconciliation Worker database operation failed")
            }
        }
    }
}

impl std::error::Error for ReconciliationWorkerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(error) => Some(error),
            Self::InvalidConfig(_) => None,
        }
    }
}

impl From<DbErr> for ReconciliationWorkerError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconciliationWorkerTick {
    Idle,
    Processed {
        request_id: Uuid,
        result: &'static str,
    },
    LeaseLost {
        request_id: Uuid,
    },
}

#[derive(Debug, Clone)]
pub(crate) struct RequestClaim {
    pub tenant_id: Uuid,
    pub request_id: Uuid,
    pub lease_owner: Uuid,
    pub generation: i64,
}

#[derive(FromQueryResult)]
struct ClaimedRequestRow {
    tenant_id: Uuid,
    id: Uuid,
    claim_generation: i64,
}

pub struct ReconciliationWorker {
    db: DatabaseConnection,
    config: ReconciliationWorkerConfig,
}

impl ReconciliationWorker {
    pub fn new(
        db: DatabaseConnection,
        config: ReconciliationWorkerConfig,
    ) -> Result<Self, ReconciliationWorkerError> {
        config
            .validate()
            .map_err(ReconciliationWorkerError::InvalidConfig)?;
        Ok(Self { db, config })
    }

    /// Claim and process at most one request. Claim arbitration and lease time
    /// are performed by PostgreSQL so multiple Core processes can share it.
    pub async fn run_once(&self) -> Result<ReconciliationWorkerTick, ReconciliationWorkerError> {
        let Some(claim) = claim_next_request(&self.db, self.config.lease_duration).await? else {
            return Ok(ReconciliationWorkerTick::Idle);
        };
        process_claim(&self.db, &claim).await
    }

    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                _ = sleep(self.config.poll_interval) => {
                    match self.run_once().await {
                        Ok(ReconciliationWorkerTick::Processed { request_id, result }) => {
                            tracing::info!(%request_id, result, "Device Plan Request intake completed");
                        }
                        Ok(ReconciliationWorkerTick::LeaseLost { request_id }) => {
                            tracing::debug!(%request_id, "Device Plan Request claim expired or was fenced");
                        }
                        Ok(ReconciliationWorkerTick::Idle) => {}
                        Err(error) => tracing::warn!(%error, "Reconciliation Worker poll failed; it will retry"),
                    }
                }
            }
        }
        tracing::debug!("Reconciliation Worker loop stopped");
    }
}

/// Atomically claim one pending request, a deferred request whose Resource no
/// longer has an active Reconciliation, or one expired claim. A fresh owner
/// UUID and strictly increasing generation fence all later writes.
pub(crate) async fn claim_next_request(
    db: &DatabaseConnection,
    lease_duration: Duration,
) -> Result<Option<RequestClaim>, ReconciliationWorkerError> {
    let lease_owner = Uuid::new_v4();
    let lease_millis = lease_duration.as_millis().min(i64::MAX as u128) as i64;
    let statement = Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Postgres,
        "WITH candidate AS ( \
             SELECT request.id FROM device_plan_requests request \
             WHERE request.status = 'pending' \
                OR (request.status = 'deferred' AND NOT EXISTS ( \
                    SELECT 1 FROM resource_reconciliations active \
                    WHERE active.tenant_id = request.tenant_id \
                      AND active.resource_id = request.resource_id \
                      AND active.status IN ('pending','processing','plan_ready','awaiting_approval','ready_to_execute','executing','verification_pending','indeterminate') \
                )) \
                OR (request.status = 'claimed' AND request.lease_until <= clock_timestamp()) \
             ORDER BY request.created_at ASC, request.id ASC \
             LIMIT 1 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE device_plan_requests request SET \
             status = 'claimed', \
             claim_owner = $1, \
             lease_until = clock_timestamp() + ($2::bigint * interval '1 millisecond'), \
             claim_generation = request.claim_generation + 1, \
             claimed_at = clock_timestamp(), \
             completed_at = NULL, result_code = NULL, result_message = NULL, \
             updated_at = clock_timestamp() \
         FROM candidate WHERE request.id = candidate.id \
         RETURNING request.tenant_id, request.id, request.claim_generation",
        vec![lease_owner.into(), lease_millis.into()],
    );
    let row = db.query_one_raw(statement).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let claimed = ClaimedRequestRow::from_query_result(&row, "")?;
    Ok(Some(RequestClaim {
        tenant_id: claimed.tenant_id,
        request_id: claimed.id,
        lease_owner,
        generation: claimed.claim_generation,
    }))
}

pub(crate) async fn process_claim(
    db: &DatabaseConnection,
    claim: &RequestClaim,
) -> Result<ReconciliationWorkerTick, ReconciliationWorkerError> {
    let transaction = db.begin().await?;
    let Some(request) = device_plan_request::Entity::find_by_id(claim.request_id)
        .filter(device_plan_request::Column::TenantId.eq(claim.tenant_id))
        .lock_exclusive()
        .one(&transaction)
        .await?
    else {
        transaction.rollback().await?;
        return Ok(ReconciliationWorkerTick::LeaseLost {
            request_id: claim.request_id,
        });
    };

    if request.status != "claimed"
        || request.claim_owner != Some(claim.lease_owner)
        || request.claim_generation != claim.generation
    {
        transaction.rollback().await?;
        return Ok(ReconciliationWorkerTick::LeaseLost {
            request_id: claim.request_id,
        });
    }

    // Lock the Resource row before checking the active-case slot. All Worker
    // processes use this order, so distinct requests for one Resource serialize
    // before either can create a Reconciliation.
    let resource_exists = resource::Entity::find_by_id(request.resource_id)
        .filter(resource::Column::TenantId.eq(claim.tenant_id))
        .lock_exclusive()
        .one(&transaction)
        .await?
        .is_some();
    if !resource_exists {
        return finish_failed(
            transaction,
            claim,
            "source_resource_not_found",
            "The Device Plan Request Resource no longer exists in this Tenant.",
        )
        .await;
    }

    // A transaction may have committed its Reconciliation while the caller
    // lost the response. Detect that durable stage and finish the request link
    // rather than trying to create another aggregate.
    if let Some(existing) = resource_reconciliation::Entity::find()
        .filter(resource_reconciliation::Column::TenantId.eq(claim.tenant_id))
        .filter(resource_reconciliation::Column::DevicePlanRequestId.eq(claim.request_id))
        .one(&transaction)
        .await?
    {
        return finish_terminal(
            transaction,
            claim,
            "completed",
            existing.id,
            "reconciliation_recovered",
            "Recovered the Reconciliation already committed for this request.",
        )
        .await;
    }

    if request.request_fingerprint.is_none() {
        return finish_failed(
            transaction,
            claim,
            "missing_request_fingerprint",
            "This request has no stable source fingerprint and cannot be processed safely. Submit a new plan request from current Drift evidence.",
        )
        .await;
    }

    match create_from_device_plan_request_in(&transaction, claim.tenant_id, &request).await {
        Ok(reconciliation) => {
            finish_terminal(
                transaction,
                claim,
                "completed",
                reconciliation.id,
                "reconciliation_created",
                "Created the durable Reconciliation from validated Drift evidence.",
            )
            .await
        }
        Err(ReconciliationError::AlreadyActive) => {
            let active = resource_reconciliation::Entity::find()
                .filter(resource_reconciliation::Column::TenantId.eq(claim.tenant_id))
                .filter(resource_reconciliation::Column::ResourceId.eq(request.resource_id))
                .filter(
                    resource_reconciliation::Column::Status
                        .is_in(ACTIVE_RECONCILIATION_STATES.to_vec()),
                )
                .order_by_desc(resource_reconciliation::Column::UpdatedAt)
                .order_by_desc(resource_reconciliation::Column::Id)
                .one(&transaction)
                .await?;
            match active {
                Some(active)
                    if request.request_fingerprint.is_some()
                        && active.request_fingerprint == request.request_fingerprint.as_deref().unwrap_or_default() =>
                {
                    finish_terminal(
                        transaction,
                        claim,
                        "deduplicated",
                        active.id,
                        "duplicate_request_fingerprint",
                        "The active Reconciliation has the same immutable Request Fingerprint.",
                    )
                    .await
                }
                Some(active) => {
                    finish_deferred(
                        transaction,
                        claim,
                        "active_reconciliation_conflict",
                        &format!(
                            "A different Request Fingerprint is already active for this Resource (Reconciliation {}). The request evidence is retained and will be retried after that Reconciliation becomes terminal.",
                            active.id
                        ),
                    )
                    .await
                }
                None => {
                    transaction.rollback().await?;
                    Ok(ReconciliationWorkerTick::LeaseLost {
                        request_id: claim.request_id,
                    })
                }
            }
        }
        Err(ReconciliationError::Database(error)) => {
            transaction.rollback().await?;
            Err(ReconciliationWorkerError::Database(error))
        }
        Err(error) => {
            let (code, message) = classify_intake_failure(error);
            finish_failed(transaction, claim, code, &message).await
        }
    }
}

fn classify_intake_failure(error: ReconciliationError) -> (&'static str, String) {
    match error {
        ReconciliationError::Invalid(message) => ("invalid_source_evidence", message),
        ReconciliationError::NotFound => (
            "source_evidence_not_found",
            "One or more captured Tenant-scoped source records no longer exist.".into(),
        ),
        ReconciliationError::Conflict(message) => ("stale_source_evidence", message),
        ReconciliationError::Unsupported(message) => ("unsupported_source_evidence", message),
        ReconciliationError::StaleRevision => (
            "stale_source_revision",
            "The source revision changed before intake completed.".into(),
        ),
        ReconciliationError::AlreadyActive | ReconciliationError::Database(_) => (
            "intake_failed",
            "The request could not be processed safely.".into(),
        ),
    }
}

async fn finish_failed(
    transaction: sea_orm::DatabaseTransaction,
    claim: &RequestClaim,
    result_code: &str,
    result_message: &str,
) -> Result<ReconciliationWorkerTick, ReconciliationWorkerError> {
    finish_request(
        transaction,
        claim,
        "failed",
        None,
        result_code,
        result_message,
    )
    .await
}

async fn finish_deferred(
    transaction: sea_orm::DatabaseTransaction,
    claim: &RequestClaim,
    result_code: &str,
    result_message: &str,
) -> Result<ReconciliationWorkerTick, ReconciliationWorkerError> {
    finish_request(
        transaction,
        claim,
        "deferred",
        None,
        result_code,
        result_message,
    )
    .await
}

async fn finish_terminal(
    transaction: sea_orm::DatabaseTransaction,
    claim: &RequestClaim,
    status: &str,
    reconciliation_id: Uuid,
    result_code: &str,
    result_message: &str,
) -> Result<ReconciliationWorkerTick, ReconciliationWorkerError> {
    finish_request(
        transaction,
        claim,
        status,
        Some(reconciliation_id),
        result_code,
        result_message,
    )
    .await
}

async fn finish_request(
    transaction: sea_orm::DatabaseTransaction,
    claim: &RequestClaim,
    status: &str,
    reconciliation_id: Option<Uuid>,
    result_code: &str,
    result_message: &str,
) -> Result<ReconciliationWorkerTick, ReconciliationWorkerError> {
    let updated = transaction
        .execute_raw(Statement::from_sql_and_values(
            sea_orm::DatabaseBackend::Postgres,
            "UPDATE device_plan_requests SET \
                 status = $5, claim_owner = NULL, lease_until = NULL, \
                 resource_reconciliation_id = $6, result_code = $7, result_message = $8, \
                 completed_at = CASE WHEN $5 = 'deferred' THEN NULL ELSE clock_timestamp() END, \
                 updated_at = clock_timestamp() \
             WHERE tenant_id = $1 AND id = $2 AND status = 'claimed' \
               AND claim_owner = $3 AND claim_generation = $4 \
               AND lease_until > clock_timestamp()",
            vec![
                claim.tenant_id.into(),
                claim.request_id.into(),
                claim.lease_owner.into(),
                claim.generation.into(),
                status.to_owned().into(),
                reconciliation_id.into(),
                result_code.to_owned().into(),
                result_message.to_owned().into(),
            ],
        ))
        .await?;
    if updated.rows_affected() != 1 {
        transaction.rollback().await?;
        return Ok(ReconciliationWorkerTick::LeaseLost {
            request_id: claim.request_id,
        });
    }
    transaction.commit().await?;
    Ok(ReconciliationWorkerTick::Processed {
        request_id: claim.request_id,
        result: match status {
            "completed" => "completed",
            "deduplicated" => "deduplicated",
            "deferred" => "deferred",
            _ => "failed",
        },
    })
}
