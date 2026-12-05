//! Safe, tenant-scoped Plan / Preview / Apply / Verify operations.
//!
//! Network configuration is only changed through the shared Adapter Registry.
//! This module owns workflow records, approvals, resource protections, leases,
//! and audit events; it never shells out to a device or invents adapter results.

pub mod adapter;
pub mod adapter_bridge;

use std::collections::BTreeMap;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Utc};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbErr, FromQueryResult, Statement, TransactionTrait, Value,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use sha2::{Digest, Sha256};
use tokio::task::JoinHandle;
use tracing::warn;
use uuid::Uuid;

use crate::{auth, operations::adapter::*, protection};

const MAX_PLAN_RESOURCES: usize = 100;
const MAX_PLAN_STEPS: usize = 500;

#[derive(Debug)]
pub enum OperationsError {
    Invalid(&'static str),
    NotFound,
    Conflict(&'static str),
    Protected(Uuid, String),
    MissingCapability(String),
    Adapter(AdapterError),
    Database(DbErr),
}

impl std::fmt::Display for OperationsError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) | Self::Conflict(message) => formatter.write_str(message),
            Self::NotFound => formatter.write_str("the requested Operations record was not found"),
            Self::Protected(resource_id, reason) => {
                write!(formatter, "resource {resource_id} is protected: {reason}")
            }
            Self::MissingCapability(capability) => {
                write!(
                    formatter,
                    "the Adapter does not provide required capability: {capability}"
                )
            }
            Self::Adapter(error) => write!(formatter, "Adapter operation failed: {error}"),
            Self::Database(error) => write!(formatter, "database operation failed: {error}"),
        }
    }
}

impl std::error::Error for OperationsError {}

impl From<DbErr> for OperationsError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateProtection {
    pub resource_id: Uuid,
    pub protection_kind: String,
    pub reason: String,
    pub details: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct ResourceProtection {
    pub id: Uuid,
    pub resource_id: Uuid,
    pub protection_kind: String,
    pub reason: String,
    pub details: Option<String>,
    pub started_by_principal_id: Uuid,
    pub started_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub released_by_principal_id: Option<Uuid>,
    pub released_at: Option<DateTime<Utc>>,
    pub release_kind: String,
    pub owner_kind: String,
    pub status: String,
    pub release_reason: Option<String>,
    pub policy_key: String,
    pub policy_version: i32,
    pub version: i64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreatePlan {
    pub title: String,
    pub operation: String,
    pub adapter_id: String,
    pub resource_ids: Vec<Uuid>,
    #[serde(default)]
    pub authorization_ids: BTreeMap<Uuid, Uuid>,
    pub desired_state: JsonValue,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct OperationPlan {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub title: String,
    pub operation: String,
    pub adapter_id: String,
    pub status: String,
    pub requested_by_principal_id: Uuid,
    pub desired_state: JsonValue,
    pub adapter_authorizations: JsonValue,
    pub adapter_preview: JsonValue,
    pub capabilities: JsonValue,
    pub validation: JsonValue,
    pub impact: JsonValue,
    pub preconditions: JsonValue,
    pub plan_digest: Option<String>,
    pub risk_level: String,
    pub backup_supported: bool,
    pub rollback_supported: bool,
    pub management_connection_risk: bool,
    pub approval_required: bool,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct PlanStep {
    pub id: Uuid,
    pub ordinal: i32,
    pub resource_id: Option<Uuid>,
    pub capability: String,
    pub action: String,
    pub description: String,
    pub before_state: Option<JsonValue>,
    pub desired_state: JsonValue,
    pub rollback_supported: bool,
    pub management_connection_risk: bool,
    pub status: String,
    pub last_result: JsonValue,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct PlanApproval {
    pub id: Uuid,
    pub approver_principal_id: Uuid,
    pub plan_digest: String,
    pub decision: String,
    pub comment: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct OperationRun {
    pub id: Uuid,
    pub phase: String,
    pub status: String,
    pub started_by_principal_id: Uuid,
    pub adapter_run_id: Option<String>,
    pub summary: Option<String>,
    pub result: JsonValue,
    pub error: Option<String>,
    pub started_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PlanDetails {
    #[serde(flatten)]
    pub plan: OperationPlan,
    pub resource_ids: Vec<Uuid>,
    pub steps: Vec<PlanStep>,
    pub approvals: Vec<PlanApproval>,
    pub runs: Vec<OperationRun>,
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PlanList {
    pub items: Vec<PlanSummary>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct PlanSummary {
    pub id: Uuid,
    pub title: String,
    pub operation: String,
    pub adapter_id: String,
    pub status: String,
    pub risk_level: String,
    pub approval_required: bool,
    pub management_connection_risk: bool,
    pub rollback_supported: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovePlan {
    pub plan_digest: String,
    pub decision: String,
    pub comment: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutePlan {
    pub plan_digest: String,
}

#[derive(Debug, Serialize)]
pub struct ExecutionResponse {
    pub plan: PlanDetails,
    pub run: OperationRun,
}

#[derive(Debug)]
struct ActiveRun {
    id: Uuid,
    plan: OperationPlan,
    resource_ids: Vec<Uuid>,
    request: AdapterExecutionRequest,
}

pub fn validate_create_plan(mut input: CreatePlan) -> Result<CreatePlan, OperationsError> {
    input.title = input.title.trim().to_owned();
    input.operation = input.operation.trim().to_owned();
    input.adapter_id = input.adapter_id.trim().to_owned();
    if input.title.is_empty() || input.title.chars().count() > 255 {
        return Err(OperationsError::Invalid(
            "title is required (up to 255 characters)",
        ));
    }
    if input.operation.is_empty() || input.operation.chars().count() > 100 {
        return Err(OperationsError::Invalid(
            "operation is required (up to 100 characters)",
        ));
    }
    if input.adapter_id.is_empty() || input.adapter_id.chars().count() > 255 {
        return Err(OperationsError::Invalid(
            "adapter_id is required (up to 255 characters)",
        ));
    }
    if input.resource_ids.is_empty() || input.resource_ids.len() > MAX_PLAN_RESOURCES {
        return Err(OperationsError::Invalid(
            "resource_ids must contain between 1 and 100 resources",
        ));
    }
    input.resource_ids.sort_unstable();
    input.resource_ids.dedup();
    if input.resource_ids.is_empty() || !input.desired_state.is_object() {
        return Err(OperationsError::Invalid(
            "desired_state must be a JSON object",
        ));
    }
    if input
        .authorization_ids
        .keys()
        .any(|resource_id| !input.resource_ids.contains(resource_id))
    {
        return Err(OperationsError::Invalid(
            "authorization_ids may only reference Resources included in this Plan",
        ));
    }
    let unique_authorizations = input
        .authorization_ids
        .values()
        .copied()
        .collect::<std::collections::BTreeSet<_>>();
    if unique_authorizations.len() != input.authorization_ids.len() {
        return Err(OperationsError::Invalid(
            "each Resource must use its own Discovery Authorization",
        ));
    }
    Ok(input)
}

pub fn validate_protection(
    mut input: CreateProtection,
) -> Result<CreateProtection, OperationsError> {
    input.protection_kind = input.protection_kind.trim().to_ascii_lowercase();
    input.reason = input.reason.trim().to_owned();
    input.details = input
        .details
        .map(|details| details.trim().to_owned())
        .filter(|value| !value.is_empty());
    if !matches!(input.protection_kind.as_str(), "human_work" | "maintenance") {
        return Err(OperationsError::Invalid(
            "protection_kind must be human_work or maintenance",
        ));
    }
    if input.reason.is_empty() || input.reason.chars().count() > 500 {
        return Err(OperationsError::Invalid(
            "reason is required (up to 500 characters)",
        ));
    }
    if input
        .details
        .as_ref()
        .is_some_and(|details| details.chars().count() > 4000)
    {
        return Err(OperationsError::Invalid(
            "details must be at most 4000 characters",
        ));
    }
    if input.expires_at.is_some_and(|expiry| expiry <= Utc::now()) {
        return Err(OperationsError::Invalid("expires_at must be in the future"));
    }
    Ok(input)
}

pub async fn create_protection(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    input: CreateProtection,
) -> Result<ResourceProtection, OperationsError> {
    let input = validate_protection(input)?;
    let tx = db.begin().await?;
    ensure_resources(&tx, tenant_id, &[input.resource_id]).await?;
    lock_resources(&tx, tenant_id, &[input.resource_id]).await?;
    protection::expire_due_for_resources(&tx, tenant_id, &[input.resource_id]).await?;
    let running: Option<RunLock> = fetch_one(
        &tx,
        "SELECT run_id FROM operation_resource_locks WHERE tenant_id = $1 AND resource_id = $2 AND lease_expires_at > clock_timestamp()",
        vec![tenant_id.into(), input.resource_id.into()],
    )
    .await?;
    if running.is_some() {
        let _run_id = running.map(|value| value.run_id);
        return Err(OperationsError::Conflict(
            "a Plan is currently operating on this resource; maintenance protection can start after it finishes",
        ));
    }
    let id = Uuid::new_v4();
    let owner_id = Uuid::new_v4();
    let source_id = Uuid::new_v4();
    execute(
        &tx,
        "INSERT INTO manual_protection_sources (id, tenant_id, created_by_principal_id, reason) \
         VALUES ($1, $2, $3, $4)",
        vec![
            source_id.into(),
            tenant_id.into(),
            principal_id.into(),
            input.reason.clone().into(),
        ],
    )
    .await?;
    execute(
        &tx,
        "INSERT INTO protection_request_owners \
         (id, tenant_id, protection_request_id, owner_kind, manual_protection_source_id) \
         VALUES ($1, $2, $3, 'manual', $4)",
        vec![
            owner_id.into(),
            tenant_id.into(),
            id.into(),
            source_id.into(),
        ],
    )
    .await?;
    execute(
        &tx,
        "INSERT INTO protection_requests \
         (id, tenant_id, resource_id, protection_owner_id, protection_kind, \
          policy_key, policy_version, policy_snapshot, reason, details, \
          created_by_principal_id, effective_from, expires_at, status) \
         SELECT $1, $2, $3, $4, $5, t.policy_key, t.version, t.policy_snapshot, \
                $6, $7, $8, clock_timestamp(), $9, 'active' \
         FROM protection_policy_templates t WHERE t.policy_key = 'protection.default' AND t.is_current",
        vec![
            id.into(), tenant_id.into(), input.resource_id.into(), owner_id.into(),
            input.protection_kind.clone().into(), input.reason.clone().into(),
            input.details.clone().into(), principal_id.into(), input.expires_at.into(),
        ],
    )
    .await?;
    execute(
        &tx,
        "INSERT INTO protection_legacy_mappings \
         (tenant_id, legacy_protection_id, protection_request_id, protection_owner_id, manual_protection_source_id) \
         VALUES ($1, $2, $2, $3, $4)",
        vec![tenant_id.into(), id.into(), owner_id.into(), source_id.into()],
    )
    .await?;
    // Keep the old DTO / old Core read path usable during a rolling upgrade.
    // The mapping exists first, so the legacy import trigger recognizes this as
    // a projection of the canonical Request and does not create a second owner.
    execute(
        &tx,
        "INSERT INTO resource_protections \
         (id, tenant_id, resource_id, protection_kind, reason, details, started_by_principal_id, started_at, expires_at) \
         SELECT r.id, r.tenant_id, r.resource_id, r.protection_kind, r.reason, r.details, \
                r.created_by_principal_id, r.effective_from, r.expires_at \
         FROM protection_requests r WHERE r.tenant_id=$2 AND r.id=$1",
        vec![id.into(), tenant_id.into()],
    )
    .await?;
    auth::append_audit(
        &tx,
        tenant_id,
        Some(principal_id),
        Some(input.resource_id),
        "operations.resource_protected",
        json!({ "protection_id": id, "owner_kind": "manual", "kind": input.protection_kind, "reason": input.reason }),
    )
    .await?;
    tx.commit().await?;
    get_protection(db, tenant_id, id)
        .await?
        .ok_or(OperationsError::NotFound)
}

pub async fn list_protections(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    include_released: bool,
    limit: u64,
) -> Result<Vec<ResourceProtection>, OperationsError> {
    let sql = if include_released {
        "SELECT r.id, r.resource_id, r.protection_kind, r.reason, r.details, \
                r.created_by_principal_id AS started_by_principal_id, r.effective_from AS started_at, r.expires_at, \
                r.released_by_principal_id, r.released_at, \
                CASE WHEN r.status = 'expired' THEN 'expired' ELSE 'manual' END AS release_kind, \
                o.owner_kind, r.status, r.release_reason, r.policy_key, r.policy_version, r.version \
         FROM protection_requests r JOIN protection_request_owners o \
           ON o.tenant_id = r.tenant_id AND o.id = r.protection_owner_id \
         WHERE r.tenant_id = $1 ORDER BY r.created_at DESC, r.id DESC LIMIT $2"
    } else {
        "SELECT r.id, r.resource_id, r.protection_kind, r.reason, r.details, \
                r.created_by_principal_id AS started_by_principal_id, r.effective_from AS started_at, r.expires_at, \
                r.released_by_principal_id, r.released_at, \
                CASE WHEN r.status = 'expired' THEN 'expired' ELSE 'manual' END AS release_kind, \
                o.owner_kind, r.status, r.release_reason, r.policy_key, r.policy_version, r.version \
         FROM protection_requests r JOIN protection_request_owners o \
           ON o.tenant_id = r.tenant_id AND o.id = r.protection_owner_id \
         WHERE r.tenant_id = $1 AND r.status = 'active' \
           AND r.effective_from <= clock_timestamp() \
           AND (r.expires_at IS NULL OR r.expires_at > clock_timestamp()) \
         ORDER BY r.created_at DESC, r.id DESC LIMIT $2"
    };
    fetch_all(
        db,
        sql,
        vec![tenant_id.into(), (limit.min(500) as i64).into()],
    )
    .await
    .map_err(Into::into)
}

pub async fn release_protection(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    protection_id: Uuid,
) -> Result<bool, OperationsError> {
    let preview = get_protection(db, tenant_id, protection_id)
        .await?
        .ok_or(OperationsError::NotFound)?;
    if preview.owner_kind != "manual" {
        return Err(OperationsError::Conflict(
            "only independent manual Protection Requests can be released through this endpoint",
        ));
    }
    let tx = db.begin().await?;
    lock_resources(&tx, tenant_id, &[preview.resource_id]).await?;
    protection::expire_due_for_resources(&tx, tenant_id, &[preview.resource_id]).await?;
    let current: Option<ProtectionOwner> = fetch_one(
        &tx,
        "SELECT r.resource_id, r.status, o.owner_kind, o.manual_protection_source_id \
         FROM protection_requests r JOIN protection_request_owners o \
           ON o.tenant_id = r.tenant_id AND o.id = r.protection_owner_id \
         WHERE r.tenant_id = $1 AND r.id = $2 FOR UPDATE OF r",
        vec![tenant_id.into(), protection_id.into()],
    )
    .await?;
    let Some(current) = current else {
        return Err(OperationsError::NotFound);
    };
    if current.owner_kind != "manual" {
        return Err(OperationsError::Conflict(
            "only independent manual Protection Requests can be released through this endpoint",
        ));
    }
    if !matches!(current.status.as_str(), "active" | "pending_activation") {
        tx.rollback().await?;
        return Ok(false);
    }
    execute(
        &tx,
        "UPDATE protection_requests SET status = 'released', released_by_principal_id = $3, \
                released_at = clock_timestamp(), release_reason = 'manual API release', \
                version = version + 1, updated_at = clock_timestamp() \
         WHERE tenant_id = $1 AND id = $2 AND status IN ('active', 'pending_activation')",
        vec![tenant_id.into(), protection_id.into(), principal_id.into()],
    )
    .await?;
    execute(
        &tx,
        "UPDATE manual_protection_sources s SET closed_at = clock_timestamp(), \
                closed_by_principal_id = $3, close_reason = 'manual API release' \
         WHERE s.tenant_id = $1 AND s.id = $2 AND s.closed_at IS NULL \
           AND NOT EXISTS (SELECT 1 FROM protection_request_owners o \
               JOIN protection_requests r ON r.tenant_id = o.tenant_id AND r.protection_owner_id = o.id \
               WHERE o.tenant_id = s.tenant_id AND o.manual_protection_source_id = s.id \
                 AND r.status IN ('active', 'pending_activation'))",
        vec![tenant_id.into(), current.manual_protection_source_id.into(), principal_id.into()],
    )
    .await?;
    execute(
        &tx,
        "UPDATE resource_protections SET released_by_principal_id = $3, released_at = clock_timestamp(), release_kind = 'manual' \
         WHERE tenant_id = $1 AND id = $2 AND released_at IS NULL",
        vec![tenant_id.into(), protection_id.into(), principal_id.into()],
    )
    .await?;
    auth::append_audit(
        &tx,
        tenant_id,
        Some(principal_id),
        Some(current.resource_id),
        "operations.resource_protection_released",
        json!({ "protection_id": protection_id, "owner_kind": "manual" }),
    )
    .await?;
    tx.commit().await?;
    Ok(true)
}

#[derive(FromQueryResult)]
struct ProtectionOwner {
    resource_id: Uuid,
    status: String,
    owner_kind: String,
    manual_protection_source_id: Uuid,
}

pub async fn get_protection(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    id: Uuid,
) -> Result<Option<ResourceProtection>, DbErr> {
    fetch_one(
        db,
        "SELECT r.id, r.resource_id, r.protection_kind, r.reason, r.details, \
                r.created_by_principal_id AS started_by_principal_id, r.effective_from AS started_at, r.expires_at, \
                r.released_by_principal_id, r.released_at, \
                CASE WHEN r.status = 'expired' THEN 'expired' ELSE 'manual' END AS release_kind, \
                o.owner_kind, r.status, r.release_reason, r.policy_key, r.policy_version, r.version \
         FROM protection_requests r JOIN protection_request_owners o \
           ON o.tenant_id = r.tenant_id AND o.id = r.protection_owner_id \
         WHERE r.tenant_id = $1 AND r.id = $2",
        vec![tenant_id.into(), id.into()],
    )
    .await
}

pub async fn create_plan(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    input: CreatePlan,
) -> Result<PlanDetails, OperationsError> {
    let input = validate_create_plan(input)?;
    let tx = db.begin().await?;
    ensure_resources(&tx, tenant_id, &input.resource_ids).await?;
    ensure_protection_action(&tx, tenant_id, &input.resource_ids, "operations:plan").await?;
    let id = Uuid::new_v4();
    execute(
        &tx,
        "INSERT INTO operation_plans \
         (id, tenant_id, title, operation, adapter_id, requested_by_principal_id, desired_state, adapter_authorizations) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        vec![
            id.into(), tenant_id.into(), input.title.clone().into(), input.operation.clone().into(),
            input.adapter_id.clone().into(), principal_id.into(), input.desired_state.clone().into(),
            serde_json::to_value(&input.authorization_ids).map_err(|_| OperationsError::Invalid("could not serialize Discovery authorization IDs"))?.into(),
        ],
    )
    .await?;
    for resource_id in &input.resource_ids {
        execute(
            &tx,
            "INSERT INTO operation_plan_resources (tenant_id, plan_id, resource_id) VALUES ($1, $2, $3)",
            vec![tenant_id.into(), id.into(), (*resource_id).into()],
        )
        .await?;
    }
    auth::append_audit(
        &tx,
        tenant_id,
        Some(principal_id),
        input.resource_ids.first().copied(),
        "operations.plan_created",
        json!({ "plan_id": id, "operation": input.operation, "resources": input.resource_ids }),
    )
    .await?;
    tx.commit().await?;
    get_plan(db, tenant_id, id).await
}

pub async fn preview_plan(
    db: &DatabaseConnection,
    registry: &dyn OperationsAdapterBridge,
    tenant_id: Uuid,
    principal_id: Uuid,
    plan_id: Uuid,
) -> Result<PlanDetails, OperationsError> {
    let details = get_plan(db, tenant_id, plan_id).await?;
    let authorization_ids: BTreeMap<Uuid, Uuid> =
        serde_json::from_value(details.plan.adapter_authorizations.clone()).map_err(|_| {
            OperationsError::Conflict("the saved Discovery authorization mapping is invalid")
        })?;
    let authorization_snapshot = authorization_target_snapshot(
        db,
        tenant_id,
        &details.plan.adapter_id,
        &details.resource_ids,
        &authorization_ids,
    )
    .await?;
    if !matches!(
        details.plan.status.as_str(),
        "draft"
            | "previewed"
            | "approval_required"
            | "approved"
            | "partially_applied"
            | "failed"
            | "verification_failed"
            | "stale"
    ) {
        return Err(OperationsError::Conflict(
            "this plan cannot be previewed while an operation is running or after it has completed",
        ));
    }
    ensure_protection_action(db, tenant_id, &details.resource_ids, "operations:preview").await?;

    let capability_report = registry
        .get_capabilities(
            tenant_id,
            &details.plan.adapter_id,
            &details.resource_ids,
            &authorization_ids,
            &authorization_snapshot.targets,
            &details.plan.desired_state,
        )
        .await
        .map_err(OperationsError::Adapter)?;
    if capability_report.adapter_id != details.plan.adapter_id {
        return Err(OperationsError::Conflict(
            "the registry returned capabilities for a different adapter",
        ));
    }
    let available: std::collections::BTreeSet<&str> = capability_report
        .capabilities
        .iter()
        .map(String::as_str)
        .collect();
    if !available.contains("config.validate") {
        return Err(OperationsError::MissingCapability("config.validate".into()));
    }

    let mut current_states = BTreeMap::new();
    for resource_id in &details.resource_ids {
        let state = registry
            .get_state(
                tenant_id,
                &details.plan.adapter_id,
                *resource_id,
                &authorization_ids,
                &authorization_snapshot.targets,
                &details.plan.desired_state,
            )
            .await
            .map_err(OperationsError::Adapter)?;
        current_states.insert(resource_id.to_string(), state);
    }
    let request = AdapterPlanRequest {
        tenant_id,
        adapter_id: details.plan.adapter_id.clone(),
        operation: details.plan.operation.clone(),
        resource_ids: details.resource_ids.clone(),
        authorization_ids,
        authorization_targets: authorization_snapshot.targets.clone(),
        desired_state: details.plan.desired_state.clone(),
        current_states: serde_json::to_value(&current_states)
            .map_err(|_| OperationsError::Invalid("could not serialize current state"))?,
    };
    let adapter_plan = registry
        .plan(request.clone())
        .await
        .map_err(OperationsError::Adapter)?;
    let latest_authorization_snapshot = authorization_target_snapshot(
        db,
        tenant_id,
        &details.plan.adapter_id,
        &details.resource_ids,
        &request.authorization_ids,
    )
    .await?;
    if latest_authorization_snapshot.fingerprints != authorization_snapshot.fingerprints {
        return Err(OperationsError::Conflict(
            "a Discovery authorization target changed while Preview was being generated; request a fresh Preview",
        ));
    }
    if adapter_plan.steps.is_empty() || adapter_plan.steps.len() > MAX_PLAN_STEPS {
        return Err(OperationsError::Invalid(
            "Adapter Registry returned an empty or oversized plan",
        ));
    }
    if adapter_plan.required_capabilities.is_empty()
        || adapter_plan
            .required_capabilities
            .iter()
            .any(|value| !available.contains(value.as_str()))
    {
        let missing = adapter_plan
            .required_capabilities
            .iter()
            .filter(|value| !available.contains(value.as_str()))
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        return Err(OperationsError::MissingCapability(missing));
    }
    if !matches!(
        adapter_plan.risk_level.as_str(),
        "normal" | "elevated" | "high" | "critical"
    ) {
        return Err(OperationsError::Invalid(
            "Adapter Registry returned an unknown risk level",
        ));
    }
    if adapter_plan.steps.iter().any(|step| {
        step.capability.trim().is_empty()
            || step.action.trim().is_empty()
            || step.description.trim().is_empty()
    }) {
        return Err(OperationsError::Invalid(
            "Adapter Registry returned an incomplete plan step",
        ));
    }

    let backup_supported = adapter_plan.backup_supported && available.contains("config.backup");
    let rollback_supported = adapter_plan.rollback_supported
        && available.contains("config.rollback")
        && backup_supported;
    let management_connection_risk = adapter_plan.management_connection_risk
        || adapter_plan
            .steps
            .iter()
            .any(|step| step.management_connection_risk);
    let approval_required = matches!(adapter_plan.risk_level.as_str(), "high" | "critical")
        || !backup_supported
        || !rollback_supported
        || management_connection_risk;
    let preconditions = json!({
        "resource_states": current_states,
        "adapter": adapter_plan.preconditions,
        "authorization_target_fingerprints": authorization_snapshot.fingerprints,
    });
    let adapter_preview = serde_json::to_value(&adapter_plan)
        .map_err(|_| OperationsError::Invalid("could not serialize adapter preview"))?;
    let capabilities = json!({ "adapter_id": capability_report.adapter_id, "available": capability_report.capabilities });
    let validation = serde_json::to_value(&adapter_plan.validation)
        .map_err(|_| OperationsError::Invalid("could not serialize validation results"))?;
    let impact = serde_json::to_value(&adapter_plan.impact)
        .map_err(|_| OperationsError::Invalid("could not serialize impact analysis"))?;
    let digest = plan_digest(
        &details.plan,
        &details.resource_ids,
        &adapter_preview,
        &capabilities,
        &preconditions,
    )?;
    let digest = digest.to_lowercase();

    let tx = db.begin().await?;
    let update_guard: Option<PlanUpdateGuard> = fetch_one(
        &tx,
        "SELECT status, plan_digest FROM operation_plans \
         WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    let Some(update_guard) = update_guard else {
        return Err(OperationsError::NotFound);
    };
    if !matches!(
        update_guard.status.as_str(),
        "draft"
            | "previewed"
            | "approval_required"
            | "approved"
            | "partially_applied"
            | "failed"
            | "verification_failed"
            | "stale"
    ) || update_guard.plan_digest != details.plan.plan_digest
    {
        return Err(OperationsError::Conflict(
            "the plan changed while the Adapter preview was being generated; request a fresh preview",
        ));
    }
    lock_resources(&tx, tenant_id, &details.resource_ids).await?;
    ensure_protection_action(&tx, tenant_id, &details.resource_ids, "operations:preview").await?;
    execute(
        &tx,
        "DELETE FROM operation_plan_steps WHERE tenant_id = $1 AND plan_id = $2",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    for (index, step) in adapter_plan.steps.iter().enumerate() {
        execute(
            &tx,
            "INSERT INTO operation_plan_steps \
             (tenant_id, plan_id, ordinal, resource_id, capability, action, description, \
              before_state, desired_state, rollback_supported, management_connection_risk) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            vec![
                tenant_id.into(),
                plan_id.into(),
                ((index + 1) as i32).into(),
                step.resource_id.into(),
                step.capability.clone().into(),
                step.action.clone().into(),
                step.description.clone().into(),
                step.before_state.clone().into(),
                step.desired_state.clone().into(),
                step.rollback_supported.into(),
                step.management_connection_risk.into(),
            ],
        )
        .await?;
    }
    let status = if approval_required {
        "approval_required"
    } else {
        "previewed"
    };
    execute(
        &tx,
        "UPDATE operation_plans SET status = $3, adapter_preview = $4, capabilities = $5, \
         validation = $6, impact = $7, preconditions = $8, plan_digest = $9, risk_level = $10, \
         backup_supported = $11, rollback_supported = $12, management_connection_risk = $13, \
         approval_required = $14, last_error = NULL, expires_at = now() + interval '30 minutes', updated_at = now() \
         WHERE tenant_id = $1 AND id = $2",
        vec![
            tenant_id.into(), plan_id.into(), status.into(), adapter_preview.into(), capabilities.into(),
            validation.into(), impact.into(), preconditions.into(), digest.clone().into(),
            adapter_plan.risk_level.clone().into(), backup_supported.into(), rollback_supported.into(),
            management_connection_risk.into(), approval_required.into(),
        ],
    )
    .await?;
    auth::append_audit(
        &tx,
        tenant_id,
        Some(principal_id),
        details.resource_ids.first().copied(),
        "operations.plan_previewed",
        json!({ "plan_id": plan_id, "plan_digest": digest, "risk_level": adapter_plan.risk_level }),
    )
    .await?;
    tx.commit().await?;
    get_plan(db, tenant_id, plan_id).await
}

pub async fn list_plans(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<PlanSummary>, OperationsError> {
    fetch_all(
        db,
        "SELECT id, title, operation, adapter_id, status, risk_level, approval_required, \
                management_connection_risk, rollback_supported, created_at, updated_at \
         FROM operation_plans WHERE tenant_id = $1 \
         ORDER BY updated_at DESC, id DESC LIMIT $2",
        vec![tenant_id.into(), (limit.min(500) as i64).into()],
    )
    .await
    .map_err(Into::into)
}

pub async fn get_plan(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    plan_id: Uuid,
) -> Result<PlanDetails, OperationsError> {
    let plan: Option<OperationPlan> = fetch_one(
        db,
        "SELECT id, tenant_id, title, operation, adapter_id, status, requested_by_principal_id, \
                desired_state, adapter_authorizations, adapter_preview, capabilities, validation, impact, preconditions, \
                plan_digest, risk_level, backup_supported, rollback_supported, \
                management_connection_risk, approval_required, last_error, created_at, updated_at, expires_at \
         FROM operation_plans WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    let Some(plan) = plan else {
        return Err(OperationsError::NotFound);
    };
    let resource_rows: Vec<PlanResourceId> = fetch_all(
        db,
        "SELECT resource_id FROM operation_plan_resources \
         WHERE tenant_id = $1 AND plan_id = $2 ORDER BY resource_id",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    let resource_ids = resource_rows
        .into_iter()
        .map(|row| row.resource_id)
        .collect();
    let steps = fetch_all(
        db,
        "SELECT id, ordinal, resource_id, capability, action, description, before_state, \
                desired_state, rollback_supported, management_connection_risk, status, last_result \
         FROM operation_plan_steps WHERE tenant_id = $1 AND plan_id = $2 ORDER BY ordinal",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    let approvals = fetch_all(
        db,
        "SELECT id, approver_principal_id, plan_digest, decision, comment, created_at \
         FROM operation_approvals WHERE tenant_id = $1 AND plan_id = $2 ORDER BY created_at, id",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    let runs = fetch_all(
        db,
        "SELECT id, phase, status, started_by_principal_id, adapter_run_id, summary, result, error, started_at, completed_at \
         FROM operation_runs WHERE tenant_id = $1 AND plan_id = $2 ORDER BY started_at DESC, id DESC",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    let warnings = plan_warnings(&plan);
    Ok(PlanDetails {
        plan,
        resource_ids,
        steps,
        approvals,
        runs,
        warnings,
    })
}

pub async fn approve_plan(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    plan_id: Uuid,
    input: ApprovePlan,
) -> Result<PlanDetails, OperationsError> {
    let digest = validate_digest(&input.plan_digest)?;
    let decision = input.decision.trim().to_ascii_lowercase();
    if !matches!(decision.as_str(), "approved" | "rejected") {
        return Err(OperationsError::Invalid(
            "decision must be approved or rejected",
        ));
    }
    let comment = input
        .comment
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    if comment
        .as_ref()
        .is_some_and(|value| value.chars().count() > 4000)
    {
        return Err(OperationsError::Invalid(
            "comment must be at most 4000 characters",
        ));
    }
    let tx = db.begin().await?;
    let plan: Option<ApprovalPlan> = fetch_one(
        &tx,
        "SELECT requested_by_principal_id, plan_digest, status, approval_required \
         FROM operation_plans WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    let Some(plan) = plan else {
        return Err(OperationsError::NotFound);
    };
    if plan.plan_digest.as_deref() != Some(digest.as_str()) {
        return Err(OperationsError::Conflict(
            "the approval is for an outdated plan preview",
        ));
    }
    if !plan.approval_required {
        return Err(OperationsError::Conflict(
            "this plan does not require approval",
        ));
    }
    if !matches!(plan.status.as_str(), "approval_required" | "approved") {
        return Err(OperationsError::Conflict(
            "this plan is not awaiting approval",
        ));
    }
    if plan.requested_by_principal_id == principal_id {
        return Err(OperationsError::Conflict(
            "the plan creator cannot approve their own plan",
        ));
    }
    execute(
        &tx,
        "INSERT INTO operation_approvals \
         (tenant_id, plan_id, approver_principal_id, plan_digest, decision, comment) \
         VALUES ($1, $2, $3, $4, $5, $6)",
        vec![
            tenant_id.into(),
            plan_id.into(),
            principal_id.into(),
            digest.clone().into(),
            decision.clone().into(),
            comment.clone().into(),
        ],
    )
    .await?;
    let status = if decision == "approved" {
        "approved"
    } else {
        "cancelled"
    };
    execute(
        &tx,
        "UPDATE operation_plans SET status = $3, updated_at = now() WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), plan_id.into(), status.into()],
    )
    .await?;
    auth::append_audit(
        &tx,
        tenant_id,
        Some(principal_id),
        None,
        "operations.plan_approval_recorded",
        json!({ "plan_id": plan_id, "decision": decision, "plan_digest": digest }),
    )
    .await?;
    tx.commit().await?;
    get_plan(db, tenant_id, plan_id).await
}

#[derive(FromQueryResult)]
struct ApprovalPlan {
    requested_by_principal_id: Uuid,
    plan_digest: Option<String>,
    status: String,
    approval_required: bool,
}

#[derive(FromQueryResult)]
struct PlanUpdateGuard {
    status: String,
    plan_digest: Option<String>,
}

#[derive(FromQueryResult)]
struct AuthorizationTargetRow {
    resource_id: Uuid,
    adapter_id: String,
    target: JsonValue,
}

struct AuthorizationTargetSnapshot {
    targets: BTreeMap<Uuid, JsonValue>,
    fingerprints: BTreeMap<Uuid, String>,
}

/// Capture the immutable Resource / Adapter / target binding that a Plan is
/// previewed against. The fingerprint is included in the Plan digest; the
/// target itself is passed to every later bridge call and compared with the
/// currently persisted authorization immediately before adapter execution.
async fn authorization_target_snapshot(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    adapter_id: &str,
    resource_ids: &[Uuid],
    authorization_ids: &BTreeMap<Uuid, Uuid>,
) -> Result<AuthorizationTargetSnapshot, OperationsError> {
    let mut targets = BTreeMap::new();
    let mut fingerprints = BTreeMap::new();
    for (resource_id, authorization_id) in authorization_ids {
        if !resource_ids.contains(resource_id) {
            return Err(OperationsError::Conflict(
                "a Discovery authorization references a Resource outside this Plan",
            ));
        }
        let row: Option<AuthorizationTargetRow> = fetch_one(
            db,
            "SELECT resource_id, adapter_id, target FROM discovery_authorizations \
             WHERE tenant_id = $1 AND id = $2 AND resource_id = $3",
            vec![
                tenant_id.into(),
                (*authorization_id).into(),
                (*resource_id).into(),
            ],
        )
        .await?;
        let Some(row) = row else {
            return Err(OperationsError::Conflict(
                "a selected Discovery authorization no longer belongs to this Tenant and Resource",
            ));
        };
        if row.resource_id != *resource_id || row.adapter_id != adapter_id {
            return Err(OperationsError::Conflict(
                "a selected Discovery authorization belongs to a different Resource or Adapter",
            ));
        }
        let fingerprint = json_digest(&json!({
            "authorization_id": authorization_id,
            "tenant_id": tenant_id,
            "resource_id": resource_id,
            "adapter_id": adapter_id,
            "target": row.target,
        }))?;
        targets.insert(*resource_id, row.target);
        fingerprints.insert(*resource_id, fingerprint);
    }
    Ok(AuthorizationTargetSnapshot {
        targets,
        fingerprints,
    })
}

pub async fn apply_plan(
    db: &DatabaseConnection,
    registry: &dyn OperationsAdapterBridge,
    tenant_id: Uuid,
    principal_id: Uuid,
    plan_id: Uuid,
    input: ExecutePlan,
) -> Result<ExecutionResponse, OperationsError> {
    let active = start_run(
        db,
        tenant_id,
        principal_id,
        plan_id,
        "apply",
        &input.plan_digest,
    )
    .await?;
    let run_id = active.id;
    let _heartbeat = start_lock_heartbeat(db.clone(), tenant_id, plan_id, run_id);
    let result = async {
        let capabilities = registry
            .get_capabilities(
                active.request.plan.tenant_id,
                &active.plan.adapter_id,
                &active.resource_ids,
                &active.request.plan.authorization_ids,
                &active.request.plan.authorization_targets,
                &active.request.plan.desired_state,
            )
            .await
            .map_err(OperationsError::Adapter)?;
        require_capability(&capabilities, "config.apply")?;
        check_preconditions(registry, &active).await?;

        let mut execution_request = active.request.clone();
        if active.plan.backup_supported {
            require_capability(&capabilities, "config.backup")?;
            let backup = registry
                .backup_config(&active.request)
                .await
                .map_err(OperationsError::Adapter)?;
            let backup_resources: std::collections::BTreeSet<Uuid> =
                backup.backups.iter().map(|item| item.resource_id).collect();
            if !backup.supported
                || !backup.created
                || backup.backups.len() != active.resource_ids.len()
                || active
                    .resource_ids
                    .iter()
                    .any(|id| !backup_resources.contains(id))
            {
                return Err(OperationsError::Conflict(
                    "the required pre-change backup was not completed; apply was stopped",
                ));
            }
            execution_request.backup_references = backup.backups.clone();
            record_run_result(
                db,
                tenant_id,
                run_id,
                json!({
                    "plan_digest": active.request.plan_digest,
                    "backup": backup
                }),
            )
            .await?;
        }
        let report = registry
            .apply(&execution_request)
            .await
            .map_err(OperationsError::Adapter)?;
        let (status, step_count) =
            persist_step_results(db, tenant_id, plan_id, run_id, "apply", &report.steps).await?;
        if step_count == 0 {
            return Err(OperationsError::Conflict(
                "the Adapter Registry returned no execution step results",
            ));
        }
        finish_run(
            db,
            tenant_id,
            plan_id,
            run_id,
            "apply",
            &status,
            report.adapter_run_id.as_deref(),
            Some(&report.summary),
            json!({ "steps": report.steps }),
        )
        .await?;
        Ok(status)
    }
    .await;

    let final_status = match result {
        Ok(status) => status,
        Err(error) => {
            finish_run_failure(db, tenant_id, plan_id, run_id, "apply", &error.to_string()).await?;
            set_plan_error(db, tenant_id, plan_id, "failed", &error.to_string()).await?;
            release_locks(db, tenant_id, plan_id, run_id).await?;
            return Err(error);
        }
    };
    let plan_status = match final_status.as_str() {
        "succeeded" => "applied",
        "partial" => "partially_applied",
        _ => "failed",
    };
    set_plan_status(db, tenant_id, plan_id, plan_status, None).await?;
    release_locks(db, tenant_id, plan_id, run_id).await?;
    auth::append_audit(
        db,
        tenant_id,
        Some(principal_id),
        active.resource_ids.first().copied(),
        "operations.plan_applied",
        json!({ "plan_id": plan_id, "run_id": run_id, "status": final_status }),
    )
    .await?;
    Ok(ExecutionResponse {
        plan: get_plan(db, tenant_id, plan_id).await?,
        run: get_run(db, tenant_id, plan_id, run_id).await?,
    })
}

pub async fn verify_plan(
    db: &DatabaseConnection,
    registry: &dyn OperationsAdapterBridge,
    tenant_id: Uuid,
    principal_id: Uuid,
    plan_id: Uuid,
    input: ExecutePlan,
) -> Result<ExecutionResponse, OperationsError> {
    let active = start_run(
        db,
        tenant_id,
        principal_id,
        plan_id,
        "verify",
        &input.plan_digest,
    )
    .await?;
    let run_id = active.id;
    let _heartbeat = start_lock_heartbeat(db.clone(), tenant_id, plan_id, run_id);
    let result = async {
        let capabilities = registry
            .get_capabilities(
                active.request.plan.tenant_id,
                &active.plan.adapter_id,
                &active.resource_ids,
                &active.request.plan.authorization_ids,
                &active.request.plan.authorization_targets,
                &active.request.plan.desired_state,
            )
            .await
            .map_err(OperationsError::Adapter)?;
        require_capability(&capabilities, "config.verify")?;
        let report = registry
            .verify(&active.request)
            .await
            .map_err(OperationsError::Adapter)?;
        let (step_status, step_count) =
            persist_step_results(db, tenant_id, plan_id, run_id, "verify", &report.steps).await?;
        if step_count == 0 {
            return Err(OperationsError::Conflict(
                "the Adapter Registry returned no verification step results",
            ));
        }
        let status = if report.verified {
            step_status.as_str()
        } else if step_status == "partial" {
            "partial"
        } else {
            "failed"
        };
        finish_run(
            db,
            tenant_id,
            plan_id,
            run_id,
            "verify",
            status,
            None,
            Some(&report.summary),
            json!({ "verified": report.verified, "result": report.result, "steps": report.steps }),
        )
        .await?;
        Ok(if status == "succeeded" {
            "verified"
        } else {
            "verification_failed"
        })
    }
    .await;
    let status = match result {
        Ok(status) => status,
        Err(error) => {
            finish_run_failure(db, tenant_id, plan_id, run_id, "verify", &error.to_string())
                .await?;
            set_plan_error(
                db,
                tenant_id,
                plan_id,
                "verification_failed",
                &error.to_string(),
            )
            .await?;
            release_locks(db, tenant_id, plan_id, run_id).await?;
            return Err(error);
        }
    };
    set_plan_status(db, tenant_id, plan_id, status, None).await?;
    release_locks(db, tenant_id, plan_id, run_id).await?;
    auth::append_audit(
        db,
        tenant_id,
        Some(principal_id),
        active.resource_ids.first().copied(),
        "operations.plan_verified",
        json!({ "plan_id": plan_id, "run_id": run_id, "status": status }),
    )
    .await?;
    Ok(ExecutionResponse {
        plan: get_plan(db, tenant_id, plan_id).await?,
        run: get_run(db, tenant_id, plan_id, run_id).await?,
    })
}

pub async fn rollback_plan(
    db: &DatabaseConnection,
    registry: &dyn OperationsAdapterBridge,
    tenant_id: Uuid,
    principal_id: Uuid,
    plan_id: Uuid,
    input: ExecutePlan,
) -> Result<ExecutionResponse, OperationsError> {
    let active = start_run(
        db,
        tenant_id,
        principal_id,
        plan_id,
        "rollback",
        &input.plan_digest,
    )
    .await?;
    let run_id = active.id;
    let _heartbeat = start_lock_heartbeat(db.clone(), tenant_id, plan_id, run_id);
    let result = async {
        if !active.plan.rollback_supported {
            return Err(OperationsError::Conflict("this plan cannot be rolled back by its Adapter"));
        }
        let mut rollback_request = active.request.clone();
        let backup = load_latest_backup_report(db, tenant_id, plan_id, &active.request.plan_digest).await?;
        let backup_resources: std::collections::BTreeSet<Uuid> = backup.backups.iter()
            .map(|item| item.resource_id)
            .collect();
        if backup.backups.len() != active.resource_ids.len()
            || active.resource_ids.iter().any(|id| !backup_resources.contains(id))
        {
            return Err(OperationsError::Conflict("the latest Apply run does not contain a complete backup for every target Resource"));
        }
        let mut backup_payloads = BTreeMap::new();
        for reference in &backup.backups {
            let stored: Option<StoredBackup> = fetch_one(
                db,
                "SELECT id, resource_id, adapter_id, backup_payload \
                 FROM device_config_backups \
                 WHERE tenant_id = $1 AND id = $2 AND resource_id = $3 AND adapter_id = $4",
                vec![tenant_id.into(), reference.backup_id.into(), reference.resource_id.into(), active.plan.adapter_id.clone().into()],
            ).await?;
            let Some(stored) = stored else {
                return Err(OperationsError::Conflict("a referenced pre-change backup is missing or belongs to another Resource / Adapter"));
            };
            if stored.id != reference.backup_id || stored.resource_id != reference.resource_id || stored.adapter_id != active.plan.adapter_id {
                return Err(OperationsError::Conflict("a referenced pre-change backup does not match its Resource and Adapter"));
            }
            backup_payloads.insert(reference.resource_id.to_string(), stored.backup_payload);
        }
        rollback_request.backup_references = backup.backups;
        rollback_request.backup_payloads = Some(serde_json::to_value(backup_payloads)
            .map_err(|_| OperationsError::Invalid("could not load pre-change backup payloads"))?);
        let capabilities = registry.get_capabilities(active.request.plan.tenant_id, &active.plan.adapter_id, &active.resource_ids, &active.request.plan.authorization_ids, &active.request.plan.authorization_targets, &active.request.plan.desired_state)
            .await.map_err(OperationsError::Adapter)?;
        require_capability(&capabilities, "config.rollback")?;
        let report = registry.rollback(&rollback_request).await.map_err(OperationsError::Adapter)?;
        let (step_status, step_count) = persist_step_results(db, tenant_id, plan_id, run_id, "rollback", &report.steps).await?;
        if step_count == 0 {
            return Err(OperationsError::Conflict("the Adapter Registry returned no rollback step results"));
        }
        let status = step_status.as_str();
        finish_run(db, tenant_id, plan_id, run_id, "rollback", status, report.adapter_run_id.as_deref(), Some(&report.summary), json!({ "steps": report.steps })).await?;
        Ok(match status {
            "succeeded" => "rolled_back",
            "partial" => "partially_applied",
            _ => "failed",
        })
    }.await;
    let status = match result {
        Ok(status) => status,
        Err(error) => {
            finish_run_failure(
                db,
                tenant_id,
                plan_id,
                run_id,
                "rollback",
                &error.to_string(),
            )
            .await?;
            set_plan_error(db, tenant_id, plan_id, "failed", &error.to_string()).await?;
            release_locks(db, tenant_id, plan_id, run_id).await?;
            return Err(error);
        }
    };
    set_plan_status(db, tenant_id, plan_id, status, None).await?;
    release_locks(db, tenant_id, plan_id, run_id).await?;
    auth::append_audit(
        db,
        tenant_id,
        Some(principal_id),
        active.resource_ids.first().copied(),
        "operations.plan_rolled_back",
        json!({ "plan_id": plan_id, "run_id": run_id, "status": status }),
    )
    .await?;
    Ok(ExecutionResponse {
        plan: get_plan(db, tenant_id, plan_id).await?,
        run: get_run(db, tenant_id, plan_id, run_id).await?,
    })
}

async fn start_run(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    plan_id: Uuid,
    phase: &str,
    digest: &str,
) -> Result<ActiveRun, OperationsError> {
    // Lock the Plan row before examining its state. Resource leases alone leave
    // a narrow window where a second request can reuse a stale status after
    // the first request finishes and releases its leases.
    let tx = db.begin().await?;
    let guard: Option<PlanRunGuard> = fetch_one(
        &tx,
        "SELECT id FROM operation_plans WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    if guard.is_none() {
        return Err(OperationsError::NotFound);
    }
    let details = get_plan(&tx, tenant_id, plan_id).await?;
    let digest = validate_digest(digest)?;
    let Some(stored_digest) = details.plan.plan_digest.as_deref() else {
        return Err(OperationsError::Conflict(
            "preview the plan before executing it",
        ));
    };
    if stored_digest != digest {
        return Err(OperationsError::Conflict(
            "the supplied plan digest is stale",
        ));
    }
    if details
        .plan
        .expires_at
        .is_some_and(|expiry| expiry <= Utc::now())
    {
        return Err(OperationsError::Conflict(
            "the Plan preview expired; create a new Preview before execution",
        ));
    }
    let allowed = match phase {
        "apply" => matches!(details.plan.status.as_str(), "previewed" | "approved"),
        "verify" => matches!(
            details.plan.status.as_str(),
            "applied" | "partially_applied" | "verification_failed"
        ),
        "rollback" => matches!(
            details.plan.status.as_str(),
            "applied" | "partially_applied" | "verified" | "verification_failed" | "failed"
        ),
        _ => false,
    };
    if !allowed {
        return Err(OperationsError::Conflict(
            "the plan is not in a state that permits this operation",
        ));
    }
    if phase == "apply" {
        if details.plan.approval_required {
            let approved = details.approvals.iter().any(|approval| {
                approval.decision == "approved"
                    && approval.plan_digest == digest
                    && approval.approver_principal_id != details.plan.requested_by_principal_id
            });
            if !approved || details.plan.status != "approved" {
                return Err(OperationsError::Conflict(
                    "this plan requires a current approval from another administrator",
                ));
            }
        }
        if details.plan.validation.as_array().is_some_and(|items| {
            items
                .iter()
                .any(|item| item.get("passed").and_then(JsonValue::as_bool) == Some(false))
        }) {
            return Err(OperationsError::Conflict(
                "validation contains a failed check; apply was blocked",
            ));
        }
    }
    let protection_action = match phase {
        "apply" => "operations:apply",
        "verify" => "operations:verify",
        "rollback" => "operations:rollback",
        _ => {
            return Err(OperationsError::Invalid(
                "unknown Operations execution phase",
            ));
        }
    };
    ensure_protection_action(&tx, tenant_id, &details.resource_ids, protection_action).await?;
    let adapter_plan: AdapterPlan = serde_json::from_value(details.plan.adapter_preview.clone())
        .map_err(|_| OperationsError::Conflict("the saved adapter preview is invalid"))?;
    let authorization_ids: BTreeMap<Uuid, Uuid> =
        serde_json::from_value(details.plan.adapter_authorizations.clone()).map_err(|_| {
            OperationsError::Conflict("the saved Discovery authorization mapping is invalid")
        })?;
    let authorization_snapshot = authorization_target_snapshot(
        &tx,
        tenant_id,
        &details.plan.adapter_id,
        &details.resource_ids,
        &authorization_ids,
    )
    .await?;
    let expected_fingerprints: BTreeMap<Uuid, String> = details
        .plan
        .preconditions
        .get("authorization_target_fingerprints")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| {
            OperationsError::Conflict("the saved Discovery authorization target binding is invalid")
        })?
        .unwrap_or_default();
    if authorization_snapshot.fingerprints != expected_fingerprints {
        return Err(OperationsError::Conflict(
            "a Discovery authorization target changed after Preview; generate a new Preview before execution",
        ));
    }
    let request = AdapterPlanRequest {
        tenant_id,
        adapter_id: details.plan.adapter_id.clone(),
        operation: details.plan.operation.clone(),
        resource_ids: details.resource_ids.clone(),
        authorization_ids,
        authorization_targets: authorization_snapshot.targets,
        desired_state: details.plan.desired_state.clone(),
        current_states: details
            .plan
            .preconditions
            .get("resource_states")
            .cloned()
            .unwrap_or_else(|| json!({})),
    };
    let request = AdapterExecutionRequest {
        plan_id,
        plan_digest: digest,
        actor_principal_id: principal_id,
        plan: request,
        preview: adapter_plan,
        backup_references: Vec::new(),
        backup_payloads: None,
    };

    let run_id = Uuid::new_v4();
    lock_resources(&tx, tenant_id, &details.resource_ids).await?;
    protection::expire_due_for_resources(&tx, tenant_id, &details.resource_ids).await?;
    ensure_protection_action(&tx, tenant_id, &details.resource_ids, protection_action).await?;
    execute(
        &tx,
        "INSERT INTO operation_runs (id, tenant_id, plan_id, phase, started_by_principal_id) \
         VALUES ($1, $2, $3, $4, $5)",
        vec![
            run_id.into(),
            tenant_id.into(),
            plan_id.into(),
            phase.into(),
            principal_id.into(),
        ],
    )
    .await?;
    for resource_id in &details.resource_ids {
        let inserted = execute(
            &tx,
            "INSERT INTO operation_resource_locks \
             (tenant_id, resource_id, plan_id, run_id, lease_expires_at) \
             VALUES ($1, $2, $3, $4, now() + interval '15 minutes') \
             ON CONFLICT (tenant_id, resource_id) DO UPDATE SET \
                 plan_id = EXCLUDED.plan_id, run_id = EXCLUDED.run_id, acquired_at = now(), \
                 lease_expires_at = EXCLUDED.lease_expires_at \
             WHERE operation_resource_locks.lease_expires_at <= now()",
            vec![
                tenant_id.into(),
                (*resource_id).into(),
                plan_id.into(),
                run_id.into(),
            ],
        )
        .await?;
        if inserted.rows_affected() != 1 {
            tx.rollback().await?;
            return Err(OperationsError::Conflict(
                "another operation currently holds a lock for one of these resources",
            ));
        }
    }
    if phase == "apply" {
        execute(&tx, "UPDATE operation_plans SET status = 'applying', updated_at = now() WHERE tenant_id = $1 AND id = $2", vec![tenant_id.into(), plan_id.into()]).await?;
    }
    tx.commit().await?;
    Ok(ActiveRun {
        id: run_id,
        plan: details.plan,
        resource_ids: details.resource_ids,
        request,
    })
}

#[derive(FromQueryResult)]
struct PlanRunGuard {
    #[allow(dead_code)]
    id: Uuid,
}

async fn check_preconditions(
    registry: &dyn OperationsAdapterBridge,
    active: &ActiveRun,
) -> Result<(), OperationsError> {
    let expected =
        active
            .request
            .plan
            .current_states
            .as_object()
            .ok_or(OperationsError::Conflict(
                "the saved preview has no state preconditions",
            ))?;
    for resource_id in &active.resource_ids {
        let key = resource_id.to_string();
        let expected_state = expected.get(&key).ok_or(OperationsError::Conflict(
            "the saved preview is missing a resource precondition",
        ))?;
        let current = registry
            .get_state(
                active.request.plan.tenant_id,
                &active.plan.adapter_id,
                *resource_id,
                &active.request.plan.authorization_ids,
                &active.request.plan.authorization_targets,
                &active.request.plan.desired_state,
            )
            .await
            .map_err(OperationsError::Adapter)?;
        if json_digest(expected_state)? != json_digest(&current)? {
            return Err(OperationsError::Conflict(
                "device state changed after preview; create a new preview before applying",
            ));
        }
    }
    Ok(())
}

fn require_capability(report: &CapabilityReport, capability: &str) -> Result<(), OperationsError> {
    if report.capabilities.iter().any(|item| item == capability) {
        Ok(())
    } else {
        Err(OperationsError::MissingCapability(capability.into()))
    }
}

async fn persist_step_results(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
    phase: &str,
    results: &[AdapterStepResult],
) -> Result<(String, usize), OperationsError> {
    let expected: Vec<StepOrdinal> = fetch_all(
        db,
        "SELECT ordinal FROM operation_plan_steps WHERE tenant_id = $1 AND plan_id = $2 ORDER BY ordinal",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    let expected_ordinals = expected
        .iter()
        .map(|step| step.ordinal as u32)
        .collect::<Vec<_>>();
    let aggregate = summarize_step_results(results, &expected_ordinals)?;
    for result in results {
        let status = match result.status.as_str() {
            "succeeded" | "success" => "succeeded",
            "failed" | "error" => "failed",
            "skipped" => "skipped",
            _ => unreachable!("step statuses were validated before persistence"),
        };
        let step: Option<StepId> = fetch_one(
            db,
            "SELECT id FROM operation_plan_steps WHERE tenant_id = $1 AND plan_id = $2 AND ordinal = $3",
            vec![tenant_id.into(), plan_id.into(), (result.ordinal as i32).into()],
        ).await?;
        let Some(step) = step else {
            return Err(OperationsError::Conflict(
                "Adapter Registry returned a result for an unknown plan step",
            ));
        };
        let plan_step_status = if phase == "rollback" && status == "succeeded" {
            "rolled_back"
        } else {
            status
        };
        execute(
            db,
            "UPDATE operation_plan_steps SET status = $4, last_result = $5, updated_at = now() \
             WHERE tenant_id = $1 AND plan_id = $2 AND id = $3",
            vec![
                tenant_id.into(),
                plan_id.into(),
                step.id.into(),
                plan_step_status.into(),
                result.result.clone().into(),
            ],
        )
        .await?;
        execute(
            db,
            "INSERT INTO operation_run_steps (tenant_id, run_id, plan_step_id, status, result, error, completed_at) \
             VALUES ($1, $2, $3, $4, $5, $6, now())",
            vec![tenant_id.into(), run_id.into(), step.id.into(), status.into(), result.result.clone().into(), result.error.clone().into()],
        ).await?;
    }
    Ok((aggregate.into(), results.len()))
}

fn summarize_step_results(
    results: &[AdapterStepResult],
    expected_ordinals: &[u32],
) -> Result<&'static str, OperationsError> {
    if expected_ordinals.is_empty() || results.len() != expected_ordinals.len() {
        return Err(OperationsError::Conflict(
            "the Adapter Registry returned an incomplete set of step results",
        ));
    }
    let expected = expected_ordinals
        .iter()
        .copied()
        .collect::<std::collections::BTreeSet<_>>();
    let mut seen = std::collections::BTreeSet::new();
    let mut succeeded = 0usize;
    for result in results {
        if !expected.contains(&result.ordinal) || !seen.insert(result.ordinal) {
            return Err(OperationsError::Conflict(
                "the Adapter Registry returned a duplicate or unknown plan step result",
            ));
        }
        match result.status.as_str() {
            "succeeded" | "success" => succeeded += 1,
            "failed" | "error" => {}
            "skipped" => {}
            _ => {
                return Err(OperationsError::Conflict(
                    "the Adapter Registry returned an unknown step result state",
                ));
            }
        }
    }
    if seen != expected {
        return Err(OperationsError::Conflict(
            "the Adapter Registry omitted one or more plan step results",
        ));
    }
    Ok(if succeeded == results.len() {
        "succeeded"
    } else if succeeded > 0 {
        "partial"
    } else {
        "failed"
    })
}

#[derive(FromQueryResult)]
struct StepId {
    id: Uuid,
}

#[derive(FromQueryResult)]
struct StepOrdinal {
    ordinal: i32,
}

#[derive(FromQueryResult)]
struct PlanResourceId {
    resource_id: Uuid,
}

#[derive(FromQueryResult)]
struct BackupRunResult {
    backup: JsonValue,
}

#[derive(FromQueryResult)]
struct StoredBackup {
    id: Uuid,
    resource_id: Uuid,
    adapter_id: String,
    backup_payload: JsonValue,
}

async fn load_latest_backup_report(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    plan_id: Uuid,
    plan_digest: &str,
) -> Result<BackupReport, OperationsError> {
    let run: Option<BackupRunResult> = fetch_one(
        db,
        "SELECT result -> 'backup' AS backup FROM operation_runs \
         WHERE tenant_id = $1 AND plan_id = $2 AND phase = 'apply' \
           AND result ? 'backup' AND result ->> 'plan_digest' = $3 \
         ORDER BY started_at DESC, id DESC LIMIT 1",
        vec![
            tenant_id.into(),
            plan_id.into(),
            plan_digest.to_owned().into(),
        ],
    )
    .await?;
    let Some(run) = run else {
        return Err(OperationsError::Conflict(
            "no pre-change backup is recorded for this Plan",
        ));
    };
    serde_json::from_value(run.backup)
        .map_err(|_| OperationsError::Conflict("the saved pre-change backup reference is invalid"))
}

#[allow(clippy::too_many_arguments)]
async fn finish_run(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
    _phase: &str,
    status: &str,
    adapter_run_id: Option<&str>,
    summary: Option<&str>,
    result: JsonValue,
) -> Result<(), OperationsError> {
    execute(
        db,
        "UPDATE operation_runs SET status = $4, adapter_run_id = $5, summary = $6, result = result || $7, completed_at = now() \
         WHERE tenant_id = $1 AND plan_id = $2 AND id = $3",
        vec![tenant_id.into(), plan_id.into(), run_id.into(), status.into(), adapter_run_id.map(str::to_owned).into(), summary.map(str::to_owned).into(), result.into()],
    ).await?;
    Ok(())
}

async fn finish_run_failure(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
    _phase: &str,
    message: &str,
) -> Result<(), OperationsError> {
    let safe_message: String = message.chars().take(4000).collect();
    execute(
        db,
        "UPDATE operation_runs SET status = 'failed', error = $4, completed_at = now() \
         WHERE tenant_id = $1 AND plan_id = $2 AND id = $3",
        vec![
            tenant_id.into(),
            plan_id.into(),
            run_id.into(),
            safe_message.into(),
        ],
    )
    .await?;
    Ok(())
}

async fn record_run_result(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    run_id: Uuid,
    result: JsonValue,
) -> Result<(), OperationsError> {
    execute(
        db,
        "UPDATE operation_runs SET result = result || $3 WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), run_id.into(), result.into()],
    )
    .await?;
    Ok(())
}

async fn set_plan_status(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    status: &str,
    error: Option<&str>,
) -> Result<(), OperationsError> {
    execute(db, "UPDATE operation_plans SET status = $3, last_error = $4, updated_at = now() WHERE tenant_id = $1 AND id = $2", vec![tenant_id.into(), plan_id.into(), status.into(), error.map(str::to_owned).into()]).await?;
    Ok(())
}

async fn set_plan_error(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    status: &str,
    error: &str,
) -> Result<(), OperationsError> {
    let safe_message: String = error.chars().take(4000).collect();
    set_plan_status(db, tenant_id, plan_id, status, Some(&safe_message)).await
}

async fn release_locks(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
) -> Result<(), OperationsError> {
    execute(db, "DELETE FROM operation_resource_locks WHERE tenant_id = $1 AND plan_id = $2 AND run_id = $3", vec![tenant_id.into(), plan_id.into(), run_id.into()]).await?;
    Ok(())
}

async fn get_run(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
) -> Result<OperationRun, OperationsError> {
    fetch_one(
        db,
        "SELECT id, phase, status, started_by_principal_id, adapter_run_id, summary, result, error, started_at, completed_at \
         FROM operation_runs WHERE tenant_id = $1 AND plan_id = $2 AND id = $3",
        vec![tenant_id.into(), plan_id.into(), run_id.into()],
    )
    .await?
    .ok_or(OperationsError::NotFound)
}

async fn ensure_resources(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_ids: &[Uuid],
) -> Result<(), OperationsError> {
    for id in resource_ids {
        let exists: Option<Exists> = fetch_one(
            db,
            "SELECT EXISTS(SELECT 1 FROM resources WHERE tenant_id = $1 AND id = $2) AS exists",
            vec![tenant_id.into(), (*id).into()],
        )
        .await?;
        if !exists.is_some_and(|row| row.exists) {
            return Err(OperationsError::NotFound);
        }
    }
    Ok(())
}

#[derive(FromQueryResult)]
struct Exists {
    exists: bool,
}

#[derive(FromQueryResult)]
struct RunLock {
    run_id: Uuid,
}

async fn lock_resources(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_ids: &[Uuid],
) -> Result<(), OperationsError> {
    for resource_id in resource_ids {
        let locked: Option<ResourceLock> = fetch_one(
            db,
            "SELECT id FROM resources WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
            vec![tenant_id.into(), (*resource_id).into()],
        )
        .await?;
        if locked.map(|resource| resource.id).is_none() {
            return Err(OperationsError::NotFound);
        }
    }
    Ok(())
}

#[derive(FromQueryResult)]
struct ResourceLock {
    id: Uuid,
}

struct LockHeartbeat(JoinHandle<()>);

impl Drop for LockHeartbeat {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn start_lock_heartbeat(
    db: DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
) -> LockHeartbeat {
    LockHeartbeat(tokio::spawn(async move {
        loop {
            tokio::time::sleep(StdDuration::from_secs(60)).await;
            match execute(
                &db,
                "UPDATE operation_resource_locks SET lease_expires_at = now() + interval '15 minutes' \
                 WHERE tenant_id = $1 AND plan_id = $2 AND run_id = $3",
                vec![tenant_id.into(), plan_id.into(), run_id.into()],
            )
            .await
            {
                Ok(result) if result.rows_affected() == 0 => break,
                Ok(_) => {}
                Err(error) => {
                    warn!(%error, %plan_id, %run_id, "could not renew operation resource lock");
                    break;
                }
            }
        }
    }))
}

async fn ensure_protection_action(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_ids: &[Uuid],
    action: &str,
) -> Result<(), OperationsError> {
    for resource_id in resource_ids {
        let decision = protection::evaluate(db, tenant_id, *resource_id, action).await?;
        if decision.effect == "deny" {
            let summary = protection::denial_summary(&decision);
            return Err(OperationsError::Protected(
                *resource_id,
                if summary.is_empty() {
                    format!("Effective Protection denies {action}")
                } else {
                    summary
                },
            ));
        }
    }
    Ok(())
}

fn plan_warnings(plan: &OperationPlan) -> Vec<String> {
    let mut warnings = Vec::new();
    if !plan.rollback_supported {
        warnings.push(
            "このAdapter / 機器ではRollbackできません。適用前に内容と復旧方法を確認してください。"
                .into(),
        );
    }
    if !plan.backup_supported {
        warnings.push(
            "適用前バックアップに対応していません。変更前の設定を別途保全してください。".into(),
        );
    }
    if plan.management_connection_risk {
        warnings.push(
            "管理接続が切断される可能性があります。帯域外の復旧経路を確認してください。".into(),
        );
    }
    if plan.approval_required {
        warnings.push("このPlanはApply前に別の管理者による承認が必要です。".into());
    }
    warnings
}

fn plan_digest(
    plan: &OperationPlan,
    resource_ids: &[Uuid],
    adapter_preview: &JsonValue,
    capabilities: &JsonValue,
    preconditions: &JsonValue,
) -> Result<String, OperationsError> {
    let canonical = json!({
        "plan_id": plan.id,
        "tenant_id": plan.tenant_id,
        "title": plan.title,
        "operation": plan.operation,
        "adapter_id": plan.adapter_id,
        "resource_ids": resource_ids,
        "desired_state": plan.desired_state,
        "adapter_authorizations": plan.adapter_authorizations,
        "adapter_preview": adapter_preview,
        "capabilities": capabilities,
        "preconditions": preconditions,
    });
    let bytes = serde_json::to_vec(&canonical)
        .map_err(|_| OperationsError::Invalid("could not canonicalize the Plan"))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn json_digest(value: &JsonValue) -> Result<String, OperationsError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|_| OperationsError::Invalid("could not compare observed state"))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn validate_digest(value: &str) -> Result<String, OperationsError> {
    let digest = value.trim().to_ascii_lowercase();
    if digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(OperationsError::Invalid(
            "plan_digest must be a 64 character SHA-256 hex digest",
        ));
    }
    Ok(digest)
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

async fn execute(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<sea_orm::ExecResult, DbErr> {
    db.execute_raw(statement(db, sql, values)).await
}

#[cfg(test)]
mod tests {
    use super::{
        CreatePlan, CreateProtection, summarize_step_results, validate_create_plan,
        validate_protection,
    };
    use crate::operations::adapter::AdapterStepResult;
    use chrono::{Duration, Utc};
    use serde_json::json;
    use std::collections::BTreeMap;
    use uuid::Uuid;

    #[test]
    fn normalizes_resource_plan_and_rejects_duplicate_targets() {
        let resource_id = Uuid::new_v4();
        let input = validate_create_plan(CreatePlan {
            title: " VLAN change ".into(),
            operation: " vlan.update ".into(),
            adapter_id: " linux-native ".into(),
            resource_ids: vec![resource_id, resource_id],
            authorization_ids: BTreeMap::new(),
            desired_state: json!({ "vlan_id": 20 }),
        })
        .unwrap();
        assert_eq!(input.title, "VLAN change");
        assert_eq!(input.operation, "vlan.update");
        assert_eq!(input.adapter_id, "linux-native");
        assert_eq!(input.resource_ids, vec![resource_id]);
    }

    #[test]
    fn rejects_non_object_desired_state_and_invalid_protection() {
        assert!(
            validate_create_plan(CreatePlan {
                title: "Valid".into(),
                operation: "device.apply".into(),
                adapter_id: "test".into(),
                resource_ids: vec![Uuid::new_v4()],
                authorization_ids: BTreeMap::new(),
                desired_state: json!([]),
            })
            .is_err()
        );
        assert!(
            validate_protection(CreateProtection {
                resource_id: Uuid::new_v4(),
                protection_kind: "automatic".into(),
                reason: "work".into(),
                details: None,
                expires_at: None,
            })
            .is_err()
        );
    }

    #[test]
    fn rejects_authorization_ids_for_other_resources_and_reused_authorizations() {
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let outside = Uuid::new_v4();
        let authorization = Uuid::new_v4();
        let base = || CreatePlan {
            title: "Network change".into(),
            operation: "network.configure".into(),
            adapter_id: "test".into(),
            resource_ids: vec![first, second],
            authorization_ids: BTreeMap::new(),
            desired_state: json!({ "mtu": 1500 }),
        };
        let mut outside_mapping = base();
        outside_mapping
            .authorization_ids
            .insert(outside, authorization);
        assert!(validate_create_plan(outside_mapping).is_err());

        let mut duplicate_mapping = base();
        duplicate_mapping
            .authorization_ids
            .insert(first, authorization);
        duplicate_mapping
            .authorization_ids
            .insert(second, authorization);
        assert!(validate_create_plan(duplicate_mapping).is_err());
    }

    #[test]
    fn accepts_expiring_human_work_protection_and_rejects_past_expiry() {
        let base = CreateProtection {
            resource_id: Uuid::new_v4(),
            protection_kind: " HUMAN_WORK ".into(),
            reason: "Cable replacement".into(),
            details: Some("Rack 2".into()),
            expires_at: Some(Utc::now() + Duration::hours(1)),
        };
        assert_eq!(
            validate_protection(base).unwrap().protection_kind,
            "human_work"
        );
        assert!(
            validate_protection(CreateProtection {
                resource_id: Uuid::new_v4(),
                protection_kind: "maintenance".into(),
                reason: "window".into(),
                details: None,
                expires_at: Some(Utc::now() - Duration::minutes(1)),
            })
            .is_err()
        );
    }

    #[test]
    fn accepts_only_complete_unique_execution_step_results() {
        let result = |ordinal, status: &str| AdapterStepResult {
            ordinal,
            status: status.into(),
            result: json!({ "ordinal": ordinal }),
            error: None,
        };

        assert_eq!(
            summarize_step_results(&[result(1, "succeeded"), result(2, "success")], &[1, 2])
                .unwrap(),
            "succeeded"
        );
        assert_eq!(
            summarize_step_results(
                &[
                    result(1, "succeeded"),
                    result(2, "failed"),
                    result(3, "skipped")
                ],
                &[1, 2, 3],
            )
            .unwrap(),
            "partial"
        );
        assert_eq!(
            summarize_step_results(&[result(1, "failed"), result(2, "failed")], &[1, 2]).unwrap(),
            "failed"
        );
        assert!(summarize_step_results(&[result(1, "succeeded")], &[1, 2]).is_err());
        assert!(
            summarize_step_results(&[result(1, "succeeded"), result(1, "failed")], &[1, 2])
                .is_err()
        );
        assert!(
            summarize_step_results(&[result(1, "succeeded"), result(3, "failed")], &[1, 2])
                .is_err()
        );
    }
}
