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

use crate::{auth, operations::adapter::*};

const MAX_PLAN_RESOURCES: usize = 100;
const MAX_PLAN_STEPS: usize = 500;

#[derive(Debug)]
pub enum OperationsError {
    Invalid(&'static str),
    NotFound,
    PermissionDenied,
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
            Self::PermissionDenied => formatter.write_str("Policy denied the Protection operation"),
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

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct OperationRunResolution {
    pub id: Uuid,
    pub run_id: Uuid,
    pub actor_principal_id: Uuid,
    pub decision: String,
    pub rationale: String,
    pub evidence: JsonValue,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveOperationRun {
    pub decision: String,
    pub rationale: String,
    pub evidence: JsonValue,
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
    phase: String,
    lease_owner: Uuid,
    lease_generation: i64,
    job_lease: Option<crate::jobs::JobLease>,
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
    crate::protection::create_manual_protection(db, tenant_id, principal_id, input).await
}

pub async fn list_protections(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    include_released: bool,
    limit: u64,
) -> Result<Vec<ResourceProtection>, OperationsError> {
    crate::protection::list_protections(db, tenant_id, include_released, limit).await
}

pub async fn release_protection(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    protection_id: Uuid,
) -> Result<bool, OperationsError> {
    crate::protection::release_manual_protection(db, tenant_id, principal_id, protection_id).await
}

pub async fn get_protection(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    id: Uuid,
) -> Result<Option<ResourceProtection>, DbErr> {
    crate::protection::get_protection(db, tenant_id, id).await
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
    lock_resources(&tx, tenant_id, &input.resource_ids).await?;
    ensure_action_allowed(&tx, tenant_id, &input.resource_ids, "operations:plan").await?;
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
    ensure_action_allowed(db, tenant_id, &details.resource_ids, "operations:preview").await?;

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
    ensure_action_allowed(&tx, tenant_id, &details.resource_ids, "operations:preview").await?;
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
    let approval_resources: Vec<PlanResourceId> = fetch_all(
        &tx,
        "SELECT resource_id FROM operation_plan_resources WHERE tenant_id = $1 AND plan_id = $2 ORDER BY resource_id",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    let approval_resource_ids = approval_resources
        .iter()
        .map(|row| row.resource_id)
        .collect::<Vec<_>>();
    lock_resources(&tx, tenant_id, &approval_resource_ids).await?;
    ensure_action_allowed(&tx, tenant_id, &approval_resource_ids, "operations:approve").await?;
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
    enabled: bool,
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
            "SELECT resource_id, adapter_id, target, enabled FROM discovery_authorizations \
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
        if !row.enabled {
            return Err(OperationsError::Conflict(
                "a selected Discovery authorization was disabled before Operations execution",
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
    apply_plan_inner(db, registry, tenant_id, principal_id, plan_id, input, None).await
}

/// Execute an existing, current and approved Plan on behalf of a WorkPlan Job.
/// The Job Attempt must already own every target Resource in the shared
/// Execution Ownership Registry. The first transaction atomically transfers
/// those same rows to the Operation Run.
#[allow(dead_code)] // Consumed by the separately scoped D.2-D production Job handler.
pub async fn apply_plan_for_job(
    db: &DatabaseConnection,
    registry: &dyn OperationsAdapterBridge,
    lease: &crate::jobs::JobLease,
    plan_id: Uuid,
    input: ExecutePlan,
) -> Result<ExecutionResponse, OperationsError> {
    apply_plan_inner(
        db,
        registry,
        lease.tenant_id,
        Uuid::nil(),
        plan_id,
        input,
        Some(lease),
    )
    .await
}

async fn apply_plan_inner(
    db: &DatabaseConnection,
    registry: &dyn OperationsAdapterBridge,
    tenant_id: Uuid,
    principal_id: Uuid,
    plan_id: Uuid,
    input: ExecutePlan,
    job_lease: Option<&crate::jobs::JobLease>,
) -> Result<ExecutionResponse, OperationsError> {
    let active = start_run(
        db,
        tenant_id,
        principal_id,
        plan_id,
        "apply",
        &input.plan_digest,
        job_lease,
    )
    .await?;
    let run_id = active.id;
    let _heartbeat = active.job_lease.is_none().then(|| {
        start_lock_heartbeat(
            db.clone(),
            tenant_id,
            plan_id,
            run_id,
            active.lease_owner,
            active.lease_generation,
            active.resource_ids.len(),
        )
    });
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
            if let Some(job_lease) = active.job_lease.as_ref() {
                // A backup is external I/O too. Re-check the delegated
                // requester before asking an Adapter to collect it; Apply
                // then performs the same check again at its write boundary.
                validate_job_run_before_external_start(db, &active, job_lease).await?;
            }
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
                &active,
                json!({
                    "plan_digest": active.request.plan_digest,
                    "backup": backup
                }),
            )
            .await?;
        }
        mark_external_start(db, &active).await?;
        let report = registry
            .apply(&execution_request)
            .await
            .map_err(OperationsError::Adapter)?;
        let (status, step_count) =
            persist_step_results(db, &active, "apply", &report.steps).await?;
        if step_count == 0 {
            return Err(OperationsError::Conflict(
                "the Adapter Registry returned no execution step results",
            ));
        }
        finish_run(
            db,
            &active,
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
            let indeterminate =
                finish_run_failure(db, &active, "apply", &error.to_string()).await?;
            if active.job_lease.is_some() {
                // The Job-specific failure transaction already updated the
                // Plan, Run, Resource owners, Audit, and Outbox together.
                return Err(error);
            }
            if indeterminate {
                set_plan_last_error(db, tenant_id, plan_id, &error.to_string()).await?;
            } else {
                set_plan_error(db, tenant_id, plan_id, "failed", &error.to_string()).await?;
            }
            release_locks(db, tenant_id, plan_id, run_id).await?;
            return Err(error);
        }
    };
    if active.job_lease.is_some() {
        // finish_job_run atomically committed the Plan status, Run result,
        // Resource return to the Job, and Audit / Outbox records. The direct
        // Operations post-processing below assumes an authenticated HTTP
        // Principal and would otherwise attribute a nil worker Principal.
        return Ok(ExecutionResponse {
            plan: get_plan(db, tenant_id, plan_id).await?,
            run: get_run(db, tenant_id, plan_id, run_id).await?,
        });
    }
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
    verify_plan_inner(db, registry, tenant_id, principal_id, plan_id, input, None).await
}

#[allow(dead_code)] // Consumed by the separately scoped D.2-D production Job handler.
pub async fn verify_plan_for_job(
    db: &DatabaseConnection,
    registry: &dyn OperationsAdapterBridge,
    lease: &crate::jobs::JobLease,
    plan_id: Uuid,
    input: ExecutePlan,
) -> Result<ExecutionResponse, OperationsError> {
    verify_plan_inner(
        db,
        registry,
        lease.tenant_id,
        Uuid::nil(),
        plan_id,
        input,
        Some(lease),
    )
    .await
}

async fn verify_plan_inner(
    db: &DatabaseConnection,
    registry: &dyn OperationsAdapterBridge,
    tenant_id: Uuid,
    principal_id: Uuid,
    plan_id: Uuid,
    input: ExecutePlan,
    job_lease: Option<&crate::jobs::JobLease>,
) -> Result<ExecutionResponse, OperationsError> {
    let active = start_run(
        db,
        tenant_id,
        principal_id,
        plan_id,
        "verify",
        &input.plan_digest,
        job_lease,
    )
    .await?;
    let run_id = active.id;
    let _heartbeat = active.job_lease.is_none().then(|| {
        start_lock_heartbeat(
            db.clone(),
            tenant_id,
            plan_id,
            run_id,
            active.lease_owner,
            active.lease_generation,
            active.resource_ids.len(),
        )
    });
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
        mark_external_start(db, &active).await?;
        let report = registry
            .verify(&active.request)
            .await
            .map_err(OperationsError::Adapter)?;
        let (step_status, step_count) =
            persist_step_results(db, &active, "verify", &report.steps).await?;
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
            &active,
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
            let indeterminate =
                finish_run_failure(db, &active, "verify", &error.to_string()).await?;
            if active.job_lease.is_some() {
                return Err(error);
            }
            if indeterminate {
                set_plan_last_error(db, tenant_id, plan_id, &error.to_string()).await?;
            } else {
                set_plan_error(
                    db,
                    tenant_id,
                    plan_id,
                    "verification_failed",
                    &error.to_string(),
                )
                .await?;
            }
            release_locks(db, tenant_id, plan_id, run_id).await?;
            return Err(error);
        }
    };
    if active.job_lease.is_some() {
        return Ok(ExecutionResponse {
            plan: get_plan(db, tenant_id, plan_id).await?,
            run: get_run(db, tenant_id, plan_id, run_id).await?,
        });
    }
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
    rollback_plan_inner(db, registry, tenant_id, principal_id, plan_id, input, None).await
}

#[allow(dead_code)] // Consumed by the separately scoped D.2-D production Job handler.
pub async fn rollback_plan_for_job(
    db: &DatabaseConnection,
    registry: &dyn OperationsAdapterBridge,
    lease: &crate::jobs::JobLease,
    plan_id: Uuid,
    input: ExecutePlan,
) -> Result<ExecutionResponse, OperationsError> {
    rollback_plan_inner(
        db,
        registry,
        lease.tenant_id,
        Uuid::nil(),
        plan_id,
        input,
        Some(lease),
    )
    .await
}

async fn rollback_plan_inner(
    db: &DatabaseConnection,
    registry: &dyn OperationsAdapterBridge,
    tenant_id: Uuid,
    principal_id: Uuid,
    plan_id: Uuid,
    input: ExecutePlan,
    job_lease: Option<&crate::jobs::JobLease>,
) -> Result<ExecutionResponse, OperationsError> {
    let active = start_run(
        db,
        tenant_id,
        principal_id,
        plan_id,
        "rollback",
        &input.plan_digest,
        job_lease,
    )
    .await?;
    let run_id = active.id;
    let _heartbeat = active.job_lease.is_none().then(|| {
        start_lock_heartbeat(
            db.clone(),
            tenant_id,
            plan_id,
            run_id,
            active.lease_owner,
            active.lease_generation,
            active.resource_ids.len(),
        )
    });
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
        mark_external_start(db, &active).await?;
        let report = registry.rollback(&rollback_request).await.map_err(OperationsError::Adapter)?;
        let (step_status, step_count) = persist_step_results(db, &active, "rollback", &report.steps).await?;
        if step_count == 0 {
            return Err(OperationsError::Conflict("the Adapter Registry returned no rollback step results"));
        }
        let status = step_status.as_str();
        if active.job_lease.is_some() && status != "succeeded" {
            return Err(OperationsError::Adapter(AdapterError::Failed(
                format!("Job-origin Rollback returned {status}; human reconciliation is required"),
            )));
        }
        finish_run(db, &active, "rollback", status, report.adapter_run_id.as_deref(), Some(&report.summary), json!({ "steps": report.steps })).await?;
        Ok(match status {
            "succeeded" => "rolled_back",
            "partial" => "partially_applied",
            _ => "failed",
        })
    }.await;
    let status = match result {
        Ok(status) => status,
        Err(error) => {
            let indeterminate =
                finish_run_failure(db, &active, "rollback", &error.to_string()).await?;
            if active.job_lease.is_some() {
                return Err(error);
            }
            if indeterminate {
                set_plan_last_error(db, tenant_id, plan_id, &error.to_string()).await?;
            } else {
                set_plan_error(db, tenant_id, plan_id, "failed", &error.to_string()).await?;
            }
            release_locks(db, tenant_id, plan_id, run_id).await?;
            return Err(error);
        }
    };
    if active.job_lease.is_some() {
        return Ok(ExecutionResponse {
            plan: get_plan(db, tenant_id, plan_id).await?,
            run: get_run(db, tenant_id, plan_id, run_id).await?,
        });
    }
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
    job_lease: Option<&crate::jobs::JobLease>,
) -> Result<ActiveRun, OperationsError> {
    if let Some(lease) = job_lease {
        return start_job_run(db, lease, plan_id, phase, digest).await;
    }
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
        _ => "operations:apply",
    };
    ensure_action_allowed(&tx, tenant_id, &details.resource_ids, protection_action).await?;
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
    let lease_owner = Uuid::new_v4();
    let lease_generation = 1_i64;
    lock_resources(&tx, tenant_id, &details.resource_ids).await?;
    ensure_resource_unowned(&tx, tenant_id, &details.resource_ids).await?;
    ensure_action_allowed(&tx, tenant_id, &details.resource_ids, protection_action).await?;
    execute(
        &tx,
        "SELECT set_config('marron.protection_model', 'requests', true)",
        vec![],
    )
    .await?;
    execute(
        &tx,
        "INSERT INTO operation_runs (id, tenant_id, plan_id, phase, started_by_principal_id, lease_owner, lease_generation, lease_until) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, clock_timestamp() + interval '15 minutes')",
        vec![
            run_id.into(),
            tenant_id.into(),
            plan_id.into(),
            phase.into(),
            principal_id.into(),
            lease_owner.into(),
            lease_generation.into(),
        ],
    )
    .await?;
    for resource_id in &details.resource_ids {
        let inserted = execute(
            &tx,
            "INSERT INTO resource_execution_ownerships \
             (tenant_id, resource_id, owner_kind, operation_plan_id, operation_run_id, ownership_generation, state, acquired_at, heartbeat_at, lease_expires_at) \
             VALUES ($1, $2, 'operation', $3, $4, resource_execution_next_generation($1,$2), 'active', clock_timestamp(), clock_timestamp(), clock_timestamp() + interval '15 minutes') \
             ON CONFLICT (tenant_id, resource_id) DO NOTHING",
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
        phase: phase.to_owned(),
        lease_owner,
        lease_generation,
        job_lease: None,
        plan: details.plan,
        resource_ids: details.resource_ids,
        request,
    })
}

#[derive(FromQueryResult)]
struct JobOperationBinding {
    work_plan_id: Uuid,
    task_id: Uuid,
    requested_by_principal_id: Uuid,
}

#[derive(FromQueryResult)]
struct JobOperationEligibility {
    status: String,
    task_type: String,
    work_plan_status: String,
}

#[derive(FromQueryResult)]
struct JobOperationClaim {
    cancel_requested: bool,
    lease_until: DateTime<Utc>,
}

#[derive(FromQueryResult)]
struct JobOperationOwnerSet {
    matching: i64,
    unexpected: i64,
}

#[derive(FromQueryResult)]
struct OperationsJobPrincipal {
    kind: String,
    is_system_admin: bool,
    disabled: bool,
}

#[derive(FromQueryResult)]
struct ActiveMaintenanceRoot {
    id: Uuid,
}

#[derive(FromQueryResult)]
struct JobRunOwnerGeneration {
    resource_id: Uuid,
    ownership_generation: i64,
}

fn job_operation_required_actions(
    phase: &str,
    backup_supported: bool,
) -> Result<(&'static str, Vec<&'static str>), OperationsError> {
    let action = match phase {
        "apply" => "operations:apply",
        "verify" => "operations:verify",
        "rollback" => "operations:rollback",
        _ => {
            return Err(OperationsError::Conflict(
                "unsupported Job Operations phase",
            ));
        }
    };
    let mut required = vec![action];
    match phase {
        "apply" => required.extend(["discovery:read", "devices:apply", "devices:config"]),
        "verify" => required.push("devices:verify"),
        "rollback" => required.extend([
            "discovery:read",
            "devices:apply",
            "devices:config",
            "devices:backup",
        ]),
        _ => unreachable!("phase was validated above"),
    }
    if phase == "apply" && backup_supported {
        required.push("devices:backup");
    }
    required.sort_unstable();
    required.dedup();
    Ok((action, required))
}

async fn start_job_run(
    db: &DatabaseConnection,
    lease: &crate::jobs::JobLease,
    plan_id: Uuid,
    phase: &str,
    digest: &str,
) -> Result<ActiveRun, OperationsError> {
    // D.2-A lock order: WorkPlan, matching Maintenance owner roots, Task,
    // Job/Attempt, Operation Plan, sorted Resource rows, then Registry rows.
    let tx = db.begin().await?;
    let binding: JobOperationBinding = fetch_one(
        &tx,
        "SELECT work_plan_id,task_id,requested_by_principal_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
        vec![lease.tenant_id.into(), lease.job_id.into()],
    )
    .await?
    .ok_or(OperationsError::Conflict(
        "Job-origin Operations require an immutable WorkPlan Task Job link",
    ))?;
    let work_plan: Option<PlanRunGuard> = fetch_one(
        &tx,
        "SELECT id FROM work_plans WHERE tenant_id=$1 AND id=$2 AND status IN ('in_progress','verification') FOR UPDATE",
        vec![lease.tenant_id.into(), binding.work_plan_id.into()],
    )
    .await?;
    if work_plan.is_none() {
        return Err(OperationsError::Conflict(
            "WorkPlan is no longer eligible for Job execution",
        ));
    }

    let work_plan_targets: Vec<PlanResourceId> = fetch_all(
        &tx,
        "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
        vec![lease.tenant_id.into(), binding.work_plan_id.into()],
    )
    .await?;
    let target_ids = work_plan_targets
        .into_iter()
        .map(|row| row.resource_id)
        .collect::<Vec<_>>();
    if target_ids.is_empty() || target_ids.len() > MAX_PLAN_RESOURCES {
        return Err(OperationsError::Conflict(
            "Job Operations require a bounded, non-empty WorkPlan Resource target set",
        ));
    }

    let mut maintenance_roots = Vec::new();
    for resource_id in &target_ids {
        let roots: Vec<ActiveMaintenanceRoot> = fetch_all(
            &tx,
            "SELECT m.id FROM maintenances m \
             JOIN protection_request_owners owner ON owner.tenant_id=m.tenant_id \
               AND owner.maintenance_owner_root_id=m.id AND owner.owner_kind='maintenance' \
             JOIN protection_requests request ON request.tenant_id=owner.tenant_id \
               AND request.id=owner.protection_request_id \
             WHERE m.tenant_id=$1 AND m.work_plan_id=$2 AND m.resource_id=$3 \
               AND m.status='active' AND request.status='active' \
               AND request.effective_from<=clock_timestamp() \
               AND (request.expires_at IS NULL OR request.expires_at>clock_timestamp()) \
             ORDER BY m.id FOR UPDATE OF m,owner,request",
            vec![
                lease.tenant_id.into(),
                binding.work_plan_id.into(),
                (*resource_id).into(),
            ],
        )
        .await?;
        maintenance_roots.extend(roots.into_iter().map(|row| row.id));
    }
    maintenance_roots.sort_unstable();
    maintenance_roots.dedup();

    let eligibility: Option<JobOperationEligibility> = fetch_one(
        &tx,
        "SELECT task.status,task.task_type,task.task_kind,plan.status AS work_plan_status \
         FROM work_plan_tasks task JOIN work_plans plan \
           ON plan.tenant_id=task.tenant_id AND plan.id=task.work_plan_id \
         WHERE task.tenant_id=$1 AND task.work_plan_id=$2 AND task.id=$3 \
         FOR UPDATE OF task",
        vec![
            lease.tenant_id.into(),
            binding.work_plan_id.into(),
            binding.task_id.into(),
        ],
    )
    .await?;
    if !eligibility.is_some_and(|row| {
        row.status == "running"
            && row.task_type == "automated"
            && matches!(
                row.work_plan_status.as_str(),
                "in_progress" | "verification"
            )
    }) {
        return Err(OperationsError::Conflict(
            "WorkPlan Task is no longer an eligible running Automated Task",
        ));
    }

    let claim: Option<JobOperationClaim> = fetch_one(
        &tx,
        "SELECT (job.cancel_requested_at IS NOT NULL) AS cancel_requested,job.lease_until \
         FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id \
           AND attempt.job_id=job.id AND attempt.attempt_number=$3 \
           AND attempt.lease_owner=$4 AND attempt.generation=$5 \
         WHERE job.tenant_id=$1 AND job.id=$2 AND job.status='running' \
           AND job.lease_owner=$4 AND job.generation=$5 AND job.lease_until>clock_timestamp() \
           AND attempt.status='running' FOR UPDATE OF job,attempt",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.attempt_number.into(),
            lease.lease_owner.into(),
            lease.generation.into(),
        ],
    )
    .await?;
    let Some(claim) = claim else {
        return Err(OperationsError::Conflict(
            "the exact Job Attempt lease is no longer current",
        ));
    };
    if claim.cancel_requested {
        return Err(OperationsError::Conflict(
            "Job cancellation was requested before Operations handoff",
        ));
    }

    let principal: OperationsJobPrincipal = fetch_one(
        &tx,
        "SELECT principal.kind,principal.is_system_admin, \
                COALESCE(local_user.disabled_at IS NOT NULL,false) AS disabled \
         FROM principals principal LEFT JOIN local_users local_user \
           ON local_user.principal_id=principal.id \
         WHERE principal.tenant_id=$1 AND principal.id=$2",
        vec![
            lease.tenant_id.into(),
            binding.requested_by_principal_id.into(),
        ],
    )
    .await?
    .ok_or(OperationsError::PermissionDenied)?;
    if principal.disabled {
        return Err(OperationsError::PermissionDenied);
    }
    let plan_guard: Option<PlanRunGuard> = fetch_one(
        &tx,
        "SELECT id FROM operation_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![lease.tenant_id.into(), plan_id.into()],
    )
    .await?;
    if plan_guard.is_none() {
        return Err(OperationsError::NotFound);
    }
    let details = get_plan(&tx, lease.tenant_id, plan_id).await?;
    if details.plan.requested_by_principal_id != binding.requested_by_principal_id {
        return Err(OperationsError::Conflict(
            "Operation Plan requester does not match the immutable WorkPlan Job requester",
        ));
    }
    if details.resource_ids != target_ids {
        return Err(OperationsError::Conflict(
            "Operation Plan Resources must exactly match every WorkPlan target Resource",
        ));
    }
    let digest = validate_digest(digest)?;
    if details.plan.plan_digest.as_deref() != Some(digest.as_str()) {
        return Err(OperationsError::Conflict(
            "the supplied plan digest is stale",
        ));
    }
    let calculated_digest = plan_digest(
        &details.plan,
        &details.resource_ids,
        &details.plan.adapter_preview,
        &details.plan.capabilities,
        &details.plan.preconditions,
    )?;
    if calculated_digest != digest {
        return Err(OperationsError::Conflict(
            "saved Plan content no longer matches its immutable digest",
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
            "the Plan is not in a state that permits this Job Operations phase",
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
                    "this Plan requires a current human Approval from another Principal",
                ));
            }
        }
        if details.plan.validation.as_array().is_some_and(|items| {
            items
                .iter()
                .any(|item| item.get("passed").and_then(JsonValue::as_bool) == Some(false))
        }) {
            return Err(OperationsError::Conflict(
                "validation contains a failed check; Apply was blocked",
            ));
        }
    }

    let (action, required_actions) =
        job_operation_required_actions(phase, details.plan.backup_supported)?;
    for resource_id in &details.resource_ids {
        for required in &required_actions {
            if !auth::authorize_principal(
                &tx,
                lease.tenant_id,
                binding.requested_by_principal_id,
                &principal.kind,
                principal.is_system_admin,
                required,
                Some(*resource_id),
            )
            .await?
            {
                return Err(OperationsError::PermissionDenied);
            }
        }
        let maintenance: Option<ActiveMaintenanceRoot> = fetch_one(
            &tx,
            "SELECT m.id FROM maintenances m JOIN protection_request_owners owner \
               ON owner.tenant_id=m.tenant_id AND owner.maintenance_owner_root_id=m.id AND owner.owner_kind='maintenance' \
             JOIN protection_requests request ON request.tenant_id=owner.tenant_id AND request.id=owner.protection_request_id \
             WHERE m.tenant_id=$1 AND m.work_plan_id=$2 AND m.resource_id=$3 AND m.status='active' \
               AND request.status='active' AND request.effective_from<=clock_timestamp() \
               AND (request.expires_at IS NULL OR request.expires_at>clock_timestamp()) \
             ORDER BY m.id LIMIT 1",
            vec![lease.tenant_id.into(), binding.work_plan_id.into(), (*resource_id).into()],
        )
        .await?;
        let protection_action = if maintenance.is_some() {
            "maintenance:execute"
        } else {
            action
        };
        ensure_action_allowed(&tx, lease.tenant_id, &[*resource_id], protection_action).await?;
    }

    // Resource rows serialize Job / direct Operations acquisition. The
    // Registry check happens only after these locks have been acquired.
    lock_resources(&tx, lease.tenant_id, &details.resource_ids).await?;
    ensure_resources(&tx, lease.tenant_id, &details.resource_ids).await?;

    // The initial Policy check above may have preceded a wait on one of the
    // Resource row locks. Re-check after that wait, while holding a shared
    // lock on the requester row. Policy/user mutation paths take the matching
    // exclusive lock, so authority cannot be revoked between this check and
    // the committed Job-to-Operation handoff.
    auth::lock_policy_subject_for_execution(
        &tx,
        lease.tenant_id,
        binding.requested_by_principal_id,
    )
    .await?;
    let principal: OperationsJobPrincipal = fetch_one(
        &tx,
        "SELECT principal.kind,principal.is_system_admin, \
                COALESCE(local_user.disabled_at IS NOT NULL,false) AS disabled \
         FROM principals principal LEFT JOIN local_users local_user \
           ON local_user.principal_id=principal.id \
         WHERE principal.tenant_id=$1 AND principal.id=$2",
        vec![
            lease.tenant_id.into(),
            binding.requested_by_principal_id.into(),
        ],
    )
    .await?
    .ok_or(OperationsError::PermissionDenied)?;
    if principal.disabled {
        return Err(OperationsError::PermissionDenied);
    }
    for resource_id in &details.resource_ids {
        for required in &required_actions {
            if !auth::authorize_principal(
                &tx,
                lease.tenant_id,
                binding.requested_by_principal_id,
                &principal.kind,
                principal.is_system_admin,
                required,
                Some(*resource_id),
            )
            .await?
            {
                return Err(OperationsError::PermissionDenied);
            }
        }
    }

    let expected_owners: Option<JobOperationOwnerSet> = fetch_one(
        &tx,
        "SELECT \
           (SELECT count(*) FROM resource_execution_ownerships owner \
             WHERE owner.tenant_id=$1 AND owner.owner_kind='job' AND owner.job_id=$2 \
               AND owner.job_attempt_number=$3 AND owner.job_generation=$4 \
               AND owner.job_lease_owner=$5 AND owner.state='active' \
               AND owner.work_plan_id=$6 AND owner.task_id=$7 \
               AND EXISTS (SELECT 1 FROM work_plan_resource_targets target \
                 WHERE target.tenant_id=owner.tenant_id AND target.work_plan_id=owner.work_plan_id \
                   AND target.resource_id=owner.resource_id)) AS matching, \
           (SELECT count(*) FROM resource_execution_ownerships owner \
             WHERE owner.tenant_id=$1 AND owner.owner_kind='job' AND owner.job_id=$2 \
               AND owner.job_attempt_number=$3 AND owner.job_generation=$4 \
               AND owner.job_lease_owner=$5 \
               AND (owner.work_plan_id IS DISTINCT FROM $6 OR owner.task_id IS DISTINCT FROM $7 \
                    OR NOT EXISTS (SELECT 1 FROM work_plan_resource_targets target \
                      WHERE target.tenant_id=owner.tenant_id AND target.work_plan_id=$6 \
                        AND target.resource_id=owner.resource_id))) AS unexpected",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.attempt_number.into(),
            lease.generation.into(),
            lease.lease_owner.into(),
            binding.work_plan_id.into(),
            binding.task_id.into(),
        ],
    )
    .await?;
    if expected_owners
        .as_ref()
        .map(|row| row.matching)
        .unwrap_or_default() as usize
        != details.resource_ids.len()
        || expected_owners
            .as_ref()
            .is_none_or(|row| row.unexpected != 0)
    {
        return Err(OperationsError::Conflict(
            "the exact Job Attempt does not currently own the complete WorkPlan Resource set",
        ));
    }

    let adapter_plan: AdapterPlan = serde_json::from_value(details.plan.adapter_preview.clone())
        .map_err(|_| OperationsError::Conflict("the saved Adapter Preview is invalid"))?;
    let authorization_ids: BTreeMap<Uuid, Uuid> =
        serde_json::from_value(details.plan.adapter_authorizations.clone()).map_err(|_| {
            OperationsError::Conflict("the saved Discovery authorization mapping is invalid")
        })?;
    let authorization_snapshot = authorization_target_snapshot(
        &tx,
        lease.tenant_id,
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
            "a Discovery authorization target changed after Preview; generate a new Preview",
        ));
    }
    let request = AdapterExecutionRequest {
        plan_id,
        plan_digest: digest,
        // The immutable requester is retained as backup provenance because
        // backup records require a tenant Principal FK. Policy evaluation and
        // Audit actor attribution remain in the Core / Job execution context.
        actor_principal_id: binding.requested_by_principal_id,
        plan: AdapterPlanRequest {
            tenant_id: lease.tenant_id,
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
        },
        preview: adapter_plan,
        backup_references: Vec::new(),
        backup_payloads: None,
    };

    let run_id = Uuid::new_v4();
    let run_lease_owner = Uuid::new_v4();
    let run_lease_generation = 1_i64;
    // Migration 0019 refuses new Operation Runs after Protection authority
    // has moved to Requests unless this Core transaction explicitly declares
    // that it evaluated the Request model above.
    execute(
        &tx,
        "SELECT set_config('marron.protection_model', 'requests', true)",
        vec![],
    )
    .await?;
    execute(
        &tx,
        "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,started_by_principal_id,lease_owner,lease_generation,lease_until,execution_origin,job_id,job_attempt_number,job_generation) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'job',$9,$10,$11)",
        vec![run_id.into(), lease.tenant_id.into(), plan_id.into(), phase.into(), binding.requested_by_principal_id.into(), run_lease_owner.into(), run_lease_generation.into(), claim.lease_until.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into()],
    ).await?;

    for resource_id in &details.resource_ids {
        let transferred = execute(
            &tx,
            "UPDATE resource_execution_ownerships SET owner_kind='operation',operation_plan_id=$7,operation_run_id=$8, \
                    ownership_generation=resource_execution_next_generation($1,$2),heartbeat_at=clock_timestamp(),lease_expires_at=$9 \
             WHERE tenant_id=$1 AND resource_id=$2 AND owner_kind='job' AND job_id=$3 \
               AND job_attempt_number=$4 AND job_generation=$5 AND job_lease_owner=$6 AND state='active' \
               AND work_plan_id=$10 AND task_id=$11",
            vec![lease.tenant_id.into(), (*resource_id).into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), lease.lease_owner.into(), plan_id.into(), run_id.into(), claim.lease_until.into(), binding.work_plan_id.into(), binding.task_id.into()],
        ).await?;
        if transferred.rows_affected() != 1 {
            return Err(OperationsError::Conflict(
                "atomic Job-to-Operation ownership handoff could not transfer every Resource",
            ));
        }
    }
    let ownership_generations: Vec<JobRunOwnerGeneration> = fetch_all(
        &tx,
        "SELECT resource_id,ownership_generation FROM resource_execution_ownerships \
         WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2 \
           AND job_id=$3 AND job_attempt_number=$4 AND job_generation=$5 AND job_lease_owner=$6 \
         ORDER BY resource_id",
        vec![
            lease.tenant_id.into(),
            run_id.into(),
            lease.job_id.into(),
            lease.attempt_number.into(),
            lease.generation.into(),
            lease.lease_owner.into(),
        ],
    )
    .await?;
    if ownership_generations.len() != details.resource_ids.len()
        || ownership_generations
            .iter()
            .map(|row| row.resource_id)
            .collect::<Vec<_>>()
            != details.resource_ids
    {
        return Err(OperationsError::Conflict(
            "atomic Job-to-Operation handoff could not verify every new Resource fencing generation",
        ));
    }
    if phase == "apply" {
        execute(&tx, "UPDATE operation_plans SET status='applying',updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2", vec![lease.tenant_id.into(), plan_id.into()]).await?;
    }
    let handoff = json!({
        "work_plan_id": binding.work_plan_id,
        "task_id": binding.task_id,
        "job_id": lease.job_id,
        "attempt_number": lease.attempt_number,
        "job_generation": lease.generation,
        "run_id": run_id,
        "plan_id": plan_id,
        "phase": phase,
        "requester_principal_id": binding.requested_by_principal_id,
        "resource_ids": details.resource_ids,
        "resource_ownership_generations": ownership_generations.iter().map(|row| json!({
            "resource_id": row.resource_id,
            "generation": row.ownership_generation,
        })).collect::<Vec<_>>(),
        "ownership_transferred": true,
    });
    auth::append_audit(
        &tx,
        lease.tenant_id,
        None,
        details.resource_ids.first().copied(),
        "operations.job_handoff_completed",
        handoff.clone(),
    )
    .await?;
    crate::jobs::append_outbox_event(
        &tx,
        lease.tenant_id,
        &format!("job:{}:operations-handoff:{}", lease.job_id, run_id),
        "job.operations_handoff_completed",
        "job",
        lease.job_id,
        handoff,
    )
    .await
    .map_err(|_| OperationsError::Conflict("could not persist the Job Operations handoff event"))?;
    tx.commit().await?;
    Ok(ActiveRun {
        id: run_id,
        phase: phase.to_owned(),
        lease_owner: run_lease_owner,
        lease_generation: run_lease_generation,
        job_lease: Some(lease.clone()),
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
    active: &ActiveRun,
    phase: &str,
    results: &[AdapterStepResult],
) -> Result<(String, usize), OperationsError> {
    let tenant_id = active.plan.tenant_id;
    let plan_id = active.plan.id;
    let run_id = active.id;
    let tx = db.begin().await?;
    if let Some(job_lease) = active.job_lease.as_ref() {
        lock_current_job_run(&tx, active, job_lease, true).await?;
    }
    let lease: Option<PlanRunGuard> = fetch_one(
        &tx,
        "SELECT id FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running' AND lease_owner=$4 AND lease_generation=$5 AND lease_until>clock_timestamp() FOR UPDATE",
        vec![tenant_id.into(),plan_id.into(),run_id.into(),active.lease_owner.into(),active.lease_generation.into()],
    ).await?;
    if lease.is_none() {
        return Err(OperationsError::Conflict(
            "Operation Run lease was lost before Adapter step results could be persisted",
        ));
    }
    let expected: Vec<StepOrdinal> = fetch_all(
        &tx,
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
            &tx,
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
            &tx,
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
            &tx,
            "INSERT INTO operation_run_steps (tenant_id, run_id, plan_step_id, status, result, error, completed_at) \
             VALUES ($1, $2, $3, $4, $5, $6, now())",
            vec![tenant_id.into(), run_id.into(), step.id.into(), status.into(), result.result.clone().into(), result.error.clone().into()],
        ).await?;
    }
    tx.commit().await?;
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

async fn mark_external_start(
    db: &DatabaseConnection,
    active: &ActiveRun,
) -> Result<(), OperationsError> {
    if let Some(lease) = active.job_lease.as_ref() {
        return mark_job_external_start(db, active, lease).await;
    }
    let tx = db.begin().await?;
    let updated = execute(
        &tx,
        "UPDATE operation_runs SET external_started_at=COALESCE(external_started_at,clock_timestamp()),lease_until=clock_timestamp()+interval '15 minutes' \
         WHERE tenant_id=$1 AND id=$2 AND status='running' AND lease_owner=$3 AND lease_generation=$4 AND lease_until>clock_timestamp()",
        vec![active.plan.tenant_id.into(),active.id.into(),active.lease_owner.into(),active.lease_generation.into()],
    ).await?;
    if updated.rows_affected() != 1 {
        return Err(OperationsError::Conflict(
            "Operation Run lease ownership was lost before Adapter execution",
        ));
    }
    let ownership = execute(
        &tx,
        "UPDATE resource_execution_ownerships SET heartbeat_at=clock_timestamp(),lease_expires_at=clock_timestamp()+interval '15 minutes' \
         WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2 AND state='active' AND lease_expires_at>clock_timestamp()",
        vec![active.plan.tenant_id.into(),active.id.into()],
    ).await?;
    if ownership.rows_affected() as usize != active.resource_ids.len() {
        return Err(OperationsError::Conflict(
            "Operation Run Resource ownership was lost before Adapter execution",
        ));
    }
    tx.commit().await?;
    Ok(())
}

#[derive(FromQueryResult)]
struct JobRunOwnerResource {
    resource_id: Uuid,
}

async fn lock_current_job_run(
    tx: &sea_orm::DatabaseTransaction,
    active: &ActiveRun,
    lease: &crate::jobs::JobLease,
    allow_cancel: bool,
) -> Result<DateTime<Utc>, OperationsError> {
    let binding: JobOperationBinding = fetch_one(
        tx,
        "SELECT work_plan_id,task_id,requested_by_principal_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
        vec![lease.tenant_id.into(), lease.job_id.into()],
    ).await?.ok_or(OperationsError::Conflict("Job Operations binding is missing"))?;
    if fetch_one::<PlanRunGuard>(
        tx,
        "SELECT id FROM work_plans WHERE tenant_id=$1 AND id=$2 AND status IN ('in_progress','verification') FOR UPDATE",
        vec![lease.tenant_id.into(), binding.work_plan_id.into()],
    ).await?.is_none() {
        return Err(OperationsError::Conflict("WorkPlan is not eligible for the current Job Run"));
    }
    let current_targets: Vec<PlanResourceId> = fetch_all(
        tx,
        "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
        vec![lease.tenant_id.into(), binding.work_plan_id.into()],
    ).await?;
    let current_target_ids = current_targets
        .into_iter()
        .map(|row| row.resource_id)
        .collect::<Vec<_>>();
    if current_target_ids != active.resource_ids {
        return Err(OperationsError::Conflict(
            "WorkPlan target Resources changed after the Job Operations handoff",
        ));
    }
    // Keep the D.2-A order: WorkPlan, Maintenance owner roots and their
    // Requests, Task, Job/Attempt, Operation Plan, sorted Resources, Registry.
    for resource_id in &current_target_ids {
        let _maintenance_roots: Vec<ActiveMaintenanceRoot> = fetch_all(
            tx,
            "SELECT m.id FROM maintenances m \
             JOIN protection_request_owners owner ON owner.tenant_id=m.tenant_id \
               AND owner.maintenance_owner_root_id=m.id AND owner.owner_kind='maintenance' \
             JOIN protection_requests request ON request.tenant_id=owner.tenant_id \
               AND request.id=owner.protection_request_id \
             WHERE m.tenant_id=$1 AND m.work_plan_id=$2 AND m.resource_id=$3 \
               AND m.status='active' AND request.status='active' \
               AND request.effective_from<=clock_timestamp() \
               AND (request.expires_at IS NULL OR request.expires_at>clock_timestamp()) \
             ORDER BY m.id FOR UPDATE OF m,owner,request",
            vec![
                lease.tenant_id.into(),
                binding.work_plan_id.into(),
                (*resource_id).into(),
            ],
        )
        .await?;
    }
    if fetch_one::<PlanRunGuard>(
        tx,
        "SELECT id FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND id=$3 AND status='running' AND task_type='automated' FOR UPDATE",
        vec![lease.tenant_id.into(), binding.work_plan_id.into(), binding.task_id.into()],
    ).await?.is_none() {
        return Err(OperationsError::Conflict("WorkPlan Task is not eligible for the current Job Run"));
    }
    let claim: Option<JobOperationClaim> = fetch_one(
        tx,
        "SELECT (job.cancel_requested_at IS NOT NULL) AS cancel_requested,job.lease_until \
         FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id \
           AND attempt.job_id=job.id AND attempt.attempt_number=$3 \
           AND attempt.lease_owner=$4 AND attempt.generation=$5 \
         WHERE job.tenant_id=$1 AND job.id=$2 AND job.status='running' \
           AND job.lease_owner=$4 AND job.generation=$5 AND job.lease_until>clock_timestamp() \
           AND attempt.status='running' FOR UPDATE OF job,attempt",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.attempt_number.into(),
            lease.lease_owner.into(),
            lease.generation.into(),
        ],
    )
    .await?;
    let Some(claim) = claim else {
        return Err(OperationsError::Conflict(
            "the current Job Attempt lease was lost",
        ));
    };
    if claim.cancel_requested && !allow_cancel {
        return Err(OperationsError::Conflict(
            "Job cancellation was requested before the next Operations phase",
        ));
    }
    if fetch_one::<PlanRunGuard>(
        tx,
        "SELECT id FROM operation_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![lease.tenant_id.into(), active.plan.id.into()],
    )
    .await?
    .is_none()
    {
        return Err(OperationsError::NotFound);
    }
    lock_resources(tx, lease.tenant_id, &active.resource_ids).await?;
    if fetch_one::<PlanRunGuard>(
        tx,
        "SELECT id FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 \
         AND status='running' AND execution_origin='job' AND job_id=$4 \
         AND job_attempt_number=$5 AND job_generation=$6 AND lease_owner=$7 \
         AND lease_generation=$8 AND lease_until>clock_timestamp() FOR UPDATE",
        vec![
            lease.tenant_id.into(),
            active.plan.id.into(),
            active.id.into(),
            lease.job_id.into(),
            lease.attempt_number.into(),
            lease.generation.into(),
            active.lease_owner.into(),
            active.lease_generation.into(),
        ],
    )
    .await?
    .is_none()
    {
        return Err(OperationsError::Conflict("Operation Run lease was lost"));
    }
    let owners: Vec<JobRunOwnerResource> = fetch_all(
        tx,
        "SELECT resource_id FROM resource_execution_ownerships \
         WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3 \
           AND job_id=$4 AND job_attempt_number=$5 AND job_generation=$6 AND job_lease_owner=$7 \
           AND state='active' AND lease_expires_at>clock_timestamp() ORDER BY resource_id FOR UPDATE",
        vec![lease.tenant_id.into(), active.plan.id.into(), active.id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), lease.lease_owner.into()],
    ).await?;
    let owned = owners
        .into_iter()
        .map(|row| row.resource_id)
        .collect::<Vec<_>>();
    if owned != active.resource_ids {
        return Err(OperationsError::Conflict(
            "complete Job-linked Operation Resource ownership was lost",
        ));
    }
    Ok(claim.lease_until)
}

/// Re-evaluate the immutable requester and all execution guards using the
/// same transaction that records the external-effect boundary. Adapter
/// capabilities and device preconditions are checked by the caller directly
/// before this function is reached.
async fn revalidate_job_run_authority(
    tx: &sea_orm::DatabaseTransaction,
    active: &ActiveRun,
    lease: &crate::jobs::JobLease,
) -> Result<(), OperationsError> {
    let binding: JobOperationBinding = fetch_one(
        tx,
        "SELECT work_plan_id,task_id,requested_by_principal_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
        vec![lease.tenant_id.into(), lease.job_id.into()],
    ).await?.ok_or(OperationsError::Conflict("Job Operations binding is missing"))?;
    if binding.requested_by_principal_id != active.plan.requested_by_principal_id {
        return Err(OperationsError::Conflict(
            "immutable Job requester changed after the Operations handoff",
        ));
    }

    // lock_current_job_run has already waited for and acquired every sorted
    // Resource row. Share the requester lock with Policy mutation paths
    // before reading authority, and retain it through the external-start
    // marker transaction commit.
    auth::lock_policy_subject_for_execution(tx, lease.tenant_id, binding.requested_by_principal_id)
        .await?;

    let principal: OperationsJobPrincipal = fetch_one(
        tx,
        "SELECT principal.kind,principal.is_system_admin, \
                COALESCE(local_user.disabled_at IS NOT NULL,false) AS disabled \
         FROM principals principal LEFT JOIN local_users local_user \
           ON local_user.principal_id=principal.id \
         WHERE principal.tenant_id=$1 AND principal.id=$2",
        vec![
            lease.tenant_id.into(),
            binding.requested_by_principal_id.into(),
        ],
    )
    .await?
    .ok_or(OperationsError::PermissionDenied)?;
    if principal.disabled {
        return Err(OperationsError::PermissionDenied);
    }

    let details = get_plan(tx, lease.tenant_id, active.plan.id).await?;
    if details.plan.requested_by_principal_id != binding.requested_by_principal_id
        || details.resource_ids != active.resource_ids
    {
        return Err(OperationsError::Conflict(
            "Operation Plan requester or Resource set changed after the Job handoff",
        ));
    }
    let digest = validate_digest(&active.request.plan_digest)?;
    if details.plan.plan_digest.as_deref() != Some(digest.as_str())
        || plan_digest(
            &details.plan,
            &details.resource_ids,
            &details.plan.adapter_preview,
            &details.plan.capabilities,
            &details.plan.preconditions,
        )? != digest
    {
        return Err(OperationsError::Conflict(
            "Operation Plan content or digest changed after the Job handoff",
        ));
    }
    if details.plan.risk_level != active.plan.risk_level
        || details.plan.backup_supported != active.plan.backup_supported
        || details.plan.rollback_supported != active.plan.rollback_supported
        || details.plan.management_connection_risk != active.plan.management_connection_risk
        || details.plan.approval_required != active.plan.approval_required
    {
        return Err(OperationsError::Conflict(
            "Operation Plan execution controls changed after the Job handoff",
        ));
    }
    let expiry: Option<Exists> = fetch_one(
        tx,
        "SELECT (expires_at IS NULL OR expires_at>clock_timestamp()) AS exists \
         FROM operation_plans WHERE tenant_id=$1 AND id=$2",
        vec![lease.tenant_id.into(), active.plan.id.into()],
    )
    .await?;
    if !expiry.is_some_and(|row| row.exists) {
        return Err(OperationsError::Conflict(
            "Operation Plan preview expired before the external operation boundary",
        ));
    }

    let status_allowed = match active.phase.as_str() {
        "apply" => {
            matches!(active.plan.status.as_str(), "previewed" | "approved")
                && details.plan.status == "applying"
        }
        "verify" => {
            details.plan.status == active.plan.status
                && matches!(
                    details.plan.status.as_str(),
                    "applied" | "partially_applied" | "verification_failed"
                )
        }
        "rollback" => {
            details.plan.status == active.plan.status
                && matches!(
                    details.plan.status.as_str(),
                    "applied" | "partially_applied" | "verified" | "verification_failed" | "failed"
                )
        }
        _ => false,
    };
    if !status_allowed {
        return Err(OperationsError::Conflict(
            "Operation Plan state changed before the external operation boundary",
        ));
    }
    if active.phase == "apply" {
        if details.plan.approval_required
            && !details.approvals.iter().any(|approval| {
                approval.decision == "approved"
                    && approval.plan_digest == digest
                    && approval.approver_principal_id != binding.requested_by_principal_id
            })
        {
            return Err(OperationsError::Conflict(
                "the current Plan digest has no approval from another Principal",
            ));
        }
        if details.plan.validation.as_array().is_some_and(|items| {
            items
                .iter()
                .any(|item| item.get("passed").and_then(JsonValue::as_bool) == Some(false))
        }) {
            return Err(OperationsError::Conflict(
                "Plan validation contains a failed check; external Apply was blocked",
            ));
        }
    }

    let (action, required_actions) =
        job_operation_required_actions(&active.phase, details.plan.backup_supported)?;
    let authorization_ids: BTreeMap<Uuid, Uuid> =
        serde_json::from_value(details.plan.adapter_authorizations.clone()).map_err(|_| {
            OperationsError::Conflict("the saved Discovery authorization mapping is invalid")
        })?;
    let authorization_snapshot = authorization_target_snapshot(
        tx,
        lease.tenant_id,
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
            OperationsError::Conflict("saved Discovery authorization target binding is invalid")
        })?
        .unwrap_or_default();
    if authorization_snapshot.fingerprints != expected_fingerprints {
        return Err(OperationsError::Conflict(
            "a Discovery authorization target changed before the external operation boundary",
        ));
    }

    for resource_id in &active.resource_ids {
        for required in &required_actions {
            if !auth::authorize_principal(
                tx,
                lease.tenant_id,
                binding.requested_by_principal_id,
                &principal.kind,
                principal.is_system_admin,
                required,
                Some(*resource_id),
            )
            .await?
            {
                return Err(OperationsError::PermissionDenied);
            }
        }
        let maintenance: Option<ActiveMaintenanceRoot> = fetch_one(
            tx,
            "SELECT m.id FROM maintenances m JOIN protection_request_owners owner \
               ON owner.tenant_id=m.tenant_id AND owner.maintenance_owner_root_id=m.id AND owner.owner_kind='maintenance' \
             JOIN protection_requests request ON request.tenant_id=owner.tenant_id AND request.id=owner.protection_request_id \
             WHERE m.tenant_id=$1 AND m.work_plan_id=$2 AND m.resource_id=$3 AND m.status='active' \
               AND request.status='active' AND request.effective_from<=clock_timestamp() \
               AND (request.expires_at IS NULL OR request.expires_at>clock_timestamp()) \
             ORDER BY m.id LIMIT 1",
            vec![lease.tenant_id.into(), binding.work_plan_id.into(), (*resource_id).into()],
        ).await?;
        let protection_action = if maintenance.is_some() {
            "maintenance:execute"
        } else {
            action
        };
        ensure_action_allowed(tx, lease.tenant_id, &[*resource_id], protection_action).await?;
    }
    Ok(())
}

async fn validate_job_run_before_external_start(
    db: &DatabaseConnection,
    active: &ActiveRun,
    lease: &crate::jobs::JobLease,
) -> Result<(), OperationsError> {
    let tx = db.begin().await?;
    lock_current_job_run(&tx, active, lease, false).await?;
    revalidate_job_run_authority(&tx, active, lease).await?;
    tx.commit().await?;
    Ok(())
}

async fn mark_job_external_start(
    db: &DatabaseConnection,
    active: &ActiveRun,
    lease: &crate::jobs::JobLease,
) -> Result<(), OperationsError> {
    let tx = db.begin().await?;
    let current_lease_until = lock_current_job_run(&tx, active, lease, false).await?;
    revalidate_job_run_authority(&tx, active, lease).await?;
    let attempt = execute(
        &tx,
        "UPDATE job_attempts SET external_started_at=COALESCE(external_started_at,clock_timestamp()) \
         WHERE tenant_id=$1 AND job_id=$2 AND attempt_number=$3 AND lease_owner=$4 AND generation=$5 AND status='running'",
        vec![lease.tenant_id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.lease_owner.into(), lease.generation.into()],
    ).await?;
    if attempt.rows_affected() != 1 {
        return Err(OperationsError::Conflict(
            "Job Attempt external-effect marker could not be committed",
        ));
    }
    let run_update = execute(
        &tx,
        "UPDATE operation_runs SET external_started_at=COALESCE(external_started_at,clock_timestamp()),lease_until=$9 \
         WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running' AND lease_owner=$7 \
           AND lease_generation=$8 AND lease_until>clock_timestamp() AND execution_origin='job' \
           AND job_id=$4 AND job_attempt_number=$5 AND job_generation=$6",
        vec![lease.tenant_id.into(), active.plan.id.into(), active.id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), active.lease_owner.into(), active.lease_generation.into(), current_lease_until.into()],
    ).await?;
    if run_update.rows_affected() != 1 {
        return Err(OperationsError::Conflict(
            "Operation Run external-effect marker could not be committed",
        ));
    }
    let ownership = execute(
        &tx,
        "UPDATE resource_execution_ownerships SET heartbeat_at=clock_timestamp(),lease_expires_at=$9 \
         WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3 \
           AND job_id=$4 AND job_attempt_number=$5 AND job_generation=$6 AND job_lease_owner=$7 \
           AND state='active' AND lease_expires_at>clock_timestamp()",
        vec![lease.tenant_id.into(), active.plan.id.into(), active.id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), lease.lease_owner.into(), active.lease_generation.into(), current_lease_until.into()],
    ).await?;
    if ownership.rows_affected() as usize != active.resource_ids.len() {
        return Err(OperationsError::Conflict(
            "complete Job-linked Operation Resource ownership was not present at the external boundary",
        ));
    }
    let ownership_generations: Vec<JobRunOwnerGeneration> = fetch_all(
        &tx,
        "SELECT resource_id,ownership_generation FROM resource_execution_ownerships \
         WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3 \
           AND job_id=$4 AND job_attempt_number=$5 AND job_generation=$6 AND job_lease_owner=$7 \
           AND state='active' ORDER BY resource_id",
        vec![lease.tenant_id.into(), active.plan.id.into(), active.id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), lease.lease_owner.into()],
    ).await?;
    if ownership_generations.len() != active.resource_ids.len()
        || ownership_generations
            .iter()
            .map(|row| row.resource_id)
            .collect::<Vec<_>>()
            != active.resource_ids
    {
        return Err(OperationsError::Conflict(
            "complete Job-linked Operation ownership fencing metadata could not be verified at the external boundary",
        ));
    }
    let payload = json!({
        "job_id": lease.job_id,
        "attempt_number": lease.attempt_number,
        "job_generation": lease.generation,
        "plan_id": active.plan.id,
        "run_id": active.id,
        "phase": active.phase,
        "resource_ids": active.resource_ids,
        "resource_ownership_generations": ownership_generations.iter().map(|row| json!({
            "resource_id": row.resource_id,
            "generation": row.ownership_generation,
        })).collect::<Vec<_>>(),
    });
    auth::append_audit(
        &tx,
        lease.tenant_id,
        None,
        active.resource_ids.first().copied(),
        "operations.job_external_start_recorded",
        payload.clone(),
    )
    .await?;
    crate::jobs::append_outbox_event(
        &tx,
        lease.tenant_id,
        &format!(
            "job:{}:operations-external-start:{}",
            lease.job_id, active.id
        ),
        "job.operations_external_started",
        "job",
        lease.job_id,
        payload,
    )
    .await
    .map_err(|_| {
        OperationsError::Conflict("could not persist the Job Operations external-start event")
    })?;
    tx.commit().await?;
    Ok(())
}

async fn finish_run(
    db: &DatabaseConnection,
    active: &ActiveRun,
    _phase: &str,
    status: &str,
    adapter_run_id: Option<&str>,
    summary: Option<&str>,
    result: JsonValue,
) -> Result<(), OperationsError> {
    if let Some(job_lease) = active.job_lease.as_ref() {
        return finish_job_run(
            db,
            active,
            job_lease,
            status,
            adapter_run_id,
            summary,
            result,
        )
        .await;
    }
    let tx = db.begin().await?;
    let updated = execute(
        &tx,
        "UPDATE operation_runs SET status=$5,adapter_run_id=$6,summary=$7,result=result||$8,completed_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL \
         WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running' AND lease_owner=$4 AND lease_generation=$9 AND lease_until>clock_timestamp()",
        vec![active.plan.tenant_id.into(),active.plan.id.into(),active.id.into(),active.lease_owner.into(),status.into(),adapter_run_id.map(str::to_owned).into(),summary.map(str::to_owned).into(),result.into(),active.lease_generation.into()],
    ).await?;
    if updated.rows_affected() != 1 {
        return Err(OperationsError::Conflict(
            "Operation Run lease was lost before its result could be committed",
        ));
    }
    let released = execute(
        &tx,
        "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2 AND state='active'",
        vec![active.plan.tenant_id.into(),active.id.into()],
    ).await?;
    if released.rows_affected() as usize != active.resource_ids.len() {
        return Err(OperationsError::Conflict(
            "Operation Run could not release its complete Resource ownership set",
        ));
    }
    tx.commit().await?;
    Ok(())
}

async fn finish_job_run(
    db: &DatabaseConnection,
    active: &ActiveRun,
    lease: &crate::jobs::JobLease,
    status: &str,
    adapter_run_id: Option<&str>,
    summary: Option<&str>,
    result: JsonValue,
) -> Result<(), OperationsError> {
    let tx = db.begin().await?;
    let job_lease_until = lock_current_job_run(&tx, active, lease, true).await?;
    let updated = execute(
        &tx,
        "UPDATE operation_runs SET status=$5,adapter_run_id=$6,summary=$7,result=result||$8, \
                completed_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL \
         WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running' \
           AND lease_owner=$4 AND lease_generation=$9 AND lease_until>clock_timestamp() \
           AND execution_origin='job' AND job_id=$10 AND job_attempt_number=$11 AND job_generation=$12",
        vec![active.plan.tenant_id.into(), active.plan.id.into(), active.id.into(), active.lease_owner.into(), status.into(), adapter_run_id.map(str::to_owned).into(), summary.map(str::to_owned).into(), result.clone().into(), active.lease_generation.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into()],
    ).await?;
    if updated.rows_affected() != 1 {
        return Err(OperationsError::Conflict(
            "Job-linked Operation Run lease was lost before phase completion",
        ));
    }
    let returned = execute(
        &tx,
        "UPDATE resource_execution_ownerships SET owner_kind='job',operation_plan_id=NULL,operation_run_id=NULL, \
                ownership_generation=resource_execution_next_generation(tenant_id,resource_id), \
                heartbeat_at=clock_timestamp(),lease_expires_at=$8,state='active' \
         WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3 \
           AND job_id=$4 AND job_attempt_number=$5 AND job_generation=$6 AND job_lease_owner=$7 \
           AND state='active' AND lease_expires_at>clock_timestamp()",
        vec![lease.tenant_id.into(), active.plan.id.into(), active.id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), lease.lease_owner.into(), job_lease_until.into()],
    ).await?;
    if returned.rows_affected() as usize != active.resource_ids.len() {
        return Err(OperationsError::Conflict(
            "Job Operations phase could not return the complete Resource ownership set",
        ));
    }
    let returned_generations: Vec<JobRunOwnerGeneration> = fetch_all(
        &tx,
        "SELECT resource_id,ownership_generation FROM resource_execution_ownerships \
         WHERE tenant_id=$1 AND owner_kind='job' AND job_id=$2 AND job_attempt_number=$3 \
           AND job_generation=$4 AND job_lease_owner=$5 AND work_plan_id=( \
             SELECT work_plan_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2) \
           AND task_id=(SELECT task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2) \
           AND state='active' ORDER BY resource_id",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.attempt_number.into(),
            lease.generation.into(),
            lease.lease_owner.into(),
        ],
    )
    .await?;
    if returned_generations.len() != active.resource_ids.len()
        || returned_generations
            .iter()
            .map(|row| row.resource_id)
            .collect::<Vec<_>>()
            != active.resource_ids
    {
        return Err(OperationsError::Conflict(
            "Job Operations phase returned an incomplete Resource fencing generation set",
        ));
    }
    let plan_status = match (active.phase.as_str(), status) {
        ("apply", "succeeded") => "applied",
        ("apply", "partial") => "partially_applied",
        ("apply", _) => "failed",
        ("verify", "succeeded") => "verified",
        ("verify", _) => "verification_failed",
        ("rollback", "succeeded") => "rolled_back",
        ("rollback", _) => "failed",
        _ => "failed",
    };
    execute(
        &tx,
        "UPDATE operation_plans SET status=$3,last_error=CASE WHEN $3 IN ('failed','verification_failed','partially_applied') THEN COALESCE($4,last_error) ELSE NULL END,updated_at=clock_timestamp() \
         WHERE tenant_id=$1 AND id=$2",
        vec![lease.tenant_id.into(), active.plan.id.into(), plan_status.into(), summary.map(str::to_owned).into()],
    ).await?;
    let payload = json!({
        "job_id": lease.job_id,
        "attempt_number": lease.attempt_number,
        "job_generation": lease.generation,
        "plan_id": active.plan.id,
        "run_id": active.id,
        "phase": active.phase,
        "run_status": status,
        "plan_status": plan_status,
        "resource_ids": active.resource_ids,
        "resource_ownership_generations": returned_generations.iter().map(|row| json!({
            "resource_id": row.resource_id,
            "generation": row.ownership_generation,
        })).collect::<Vec<_>>(),
        "ownership_returned_to_job": true,
    });
    auth::append_audit(
        &tx,
        lease.tenant_id,
        None,
        active.resource_ids.first().copied(),
        "operations.job_phase_completed",
        payload.clone(),
    )
    .await?;
    crate::jobs::append_outbox_event(
        &tx,
        lease.tenant_id,
        &format!(
            "job:{}:operations-phase-complete:{}",
            lease.job_id, active.id
        ),
        "job.operations_phase_completed",
        "job",
        lease.job_id,
        payload,
    )
    .await
    .map_err(|_| {
        OperationsError::Conflict("could not persist the Job Operations phase completion event")
    })?;
    tx.commit().await?;
    Ok(())
}

/// Returns true when an Adapter call may have taken effect and the Run must
/// stay fenced until a human reconciles it.
async fn finish_run_failure(
    db: &DatabaseConnection,
    active: &ActiveRun,
    phase: &str,
    message: &str,
) -> Result<bool, OperationsError> {
    if let Some(job_lease) = active.job_lease.as_ref() {
        return finish_job_run_failure(db, active, job_lease, phase, message).await;
    }
    let safe_message: String = message.chars().take(4000).collect();
    let tx = db.begin().await?;
    let state: Option<RunFailureState> = fetch_one(
        &tx,
        "SELECT external_started_at IS NOT NULL AS external_started FROM operation_runs WHERE tenant_id=$1 AND id=$2 AND status='running' AND lease_owner=$3 AND lease_generation=$4 AND lease_until>clock_timestamp() FOR UPDATE",
        vec![active.plan.tenant_id.into(),active.id.into(),active.lease_owner.into(),active.lease_generation.into()],
    ).await?;
    let Some(state) = state else {
        return Err(OperationsError::Conflict(
            "Operation Run lease was lost while recording the Adapter result",
        ));
    };
    if state.external_started {
        execute(
            &tx,
            "UPDATE operation_runs SET status='indeterminate',error=$3,lease_owner=NULL,lease_until=NULL WHERE tenant_id=$1 AND id=$2 AND status='running' AND lease_owner=$4 AND lease_generation=$5",
            vec![active.plan.tenant_id.into(),active.id.into(),safe_message.clone().into(),active.lease_owner.into(),active.lease_generation.into()],
        ).await?;
        let fenced = execute(
            &tx,
            "UPDATE resource_execution_ownerships SET state='indeterminate',lease_expires_at='infinity'::timestamptz,heartbeat_at=clock_timestamp() WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2",
            vec![active.plan.tenant_id.into(),active.id.into()],
        ).await?;
        if fenced.rows_affected() as usize != active.resource_ids.len() {
            return Err(OperationsError::Conflict(
                "Operation Run could not retain its complete Resource ownership set",
            ));
        }
    } else {
        execute(
            &tx,
            "UPDATE operation_runs SET status='failed',error=$3,completed_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL WHERE tenant_id=$1 AND id=$2 AND status='running' AND lease_owner=$4 AND lease_generation=$5",
            vec![active.plan.tenant_id.into(),active.id.into(),safe_message.clone().into(),active.lease_owner.into(),active.lease_generation.into()],
        ).await?;
        let released = execute(
            &tx,
            "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2 AND state='active'",
            vec![active.plan.tenant_id.into(),active.id.into()],
        ).await?;
        if released.rows_affected() as usize != active.resource_ids.len() {
            return Err(OperationsError::Conflict(
                "Operation Run could not release its complete Resource ownership set",
            ));
        }
    }
    auth::append_audit(
        &tx,
        active.plan.tenant_id,
        None,
        active.resource_ids.first().copied(),
        if state.external_started { "operations.run_indeterminate" } else { "operations.run_failed" },
        json!({"plan_id":active.plan.id,"run_id":active.id,"phase":phase,"reason":safe_message,"resource_ownership_retained":state.external_started}),
    ).await?;
    tx.commit().await?;
    Ok(state.external_started)
}

async fn finish_job_run_failure(
    db: &DatabaseConnection,
    active: &ActiveRun,
    lease: &crate::jobs::JobLease,
    phase: &str,
    message: &str,
) -> Result<bool, OperationsError> {
    let safe_message: String = message.chars().take(4000).collect();
    let tx = db.begin().await?;
    let job_lease_until = lock_current_job_run(&tx, active, lease, true).await?;
    let state: Option<RunFailureState> = fetch_one(
        &tx,
        "SELECT external_started_at IS NOT NULL AS external_started FROM operation_runs \
         WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running' \
           AND lease_owner=$4 AND lease_generation=$5 AND lease_until>clock_timestamp() \
           AND execution_origin='job' AND job_id=$6 AND job_attempt_number=$7 AND job_generation=$8 FOR UPDATE",
        vec![lease.tenant_id.into(), active.plan.id.into(), active.id.into(), active.lease_owner.into(), active.lease_generation.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into()],
    ).await?;
    let Some(state) = state else {
        return Err(OperationsError::Conflict(
            "Job-linked Operation Run lease was lost while recording the Adapter result",
        ));
    };
    if state.external_started {
        let updated = execute(
            &tx,
            "UPDATE operation_runs SET status='indeterminate',error=$4,lease_owner=NULL,lease_until=NULL \
             WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running' AND lease_owner=$5 AND lease_generation=$6",
            vec![lease.tenant_id.into(), active.plan.id.into(), active.id.into(), safe_message.clone().into(), active.lease_owner.into(), active.lease_generation.into()],
        ).await?;
        if updated.rows_affected() != 1 {
            return Err(OperationsError::Conflict(
                "Job-linked Operation Run could not be fenced as Indeterminate",
            ));
        }
        let fenced = execute(
            &tx,
            "UPDATE resource_execution_ownerships SET state='indeterminate',lease_expires_at='infinity'::timestamptz,heartbeat_at=clock_timestamp() \
             WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3 \
               AND job_id=$4 AND job_attempt_number=$5 AND job_generation=$6 AND job_lease_owner=$7 AND state='active'",
            vec![lease.tenant_id.into(), active.plan.id.into(), active.id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), lease.lease_owner.into()],
        ).await?;
        if fenced.rows_affected() as usize != active.resource_ids.len() {
            return Err(OperationsError::Conflict(
                "Job-linked Operation could not retain its complete Indeterminate Resource ownership set",
            ));
        }
        execute(
            &tx,
            "UPDATE operation_plans SET last_error=$3,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![lease.tenant_id.into(), active.plan.id.into(), safe_message.clone().into()],
        ).await?;
    } else {
        let updated = execute(
            &tx,
            "UPDATE operation_runs SET status='failed',error=$4,completed_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL \
             WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running' AND lease_owner=$5 AND lease_generation=$6",
            vec![lease.tenant_id.into(), active.plan.id.into(), active.id.into(), safe_message.clone().into(), active.lease_owner.into(), active.lease_generation.into()],
        ).await?;
        if updated.rows_affected() != 1 {
            return Err(OperationsError::Conflict(
                "Job-linked Operation Run could not be marked failed",
            ));
        }
        let returned = execute(
            &tx,
            "UPDATE resource_execution_ownerships SET owner_kind='job',operation_plan_id=NULL,operation_run_id=NULL, \
                    ownership_generation=resource_execution_next_generation(tenant_id,resource_id), \
                    heartbeat_at=clock_timestamp(),lease_expires_at=$8,state='active' \
             WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3 \
               AND job_id=$4 AND job_attempt_number=$5 AND job_generation=$6 AND job_lease_owner=$7 AND state='active'",
            vec![lease.tenant_id.into(), active.plan.id.into(), active.id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), lease.lease_owner.into(), job_lease_until.into()],
        ).await?;
        if returned.rows_affected() as usize != active.resource_ids.len() {
            return Err(OperationsError::Conflict(
                "failed Job-linked Operation could not return its complete Resource ownership set",
            ));
        }
        let plan_status = match phase {
            "apply" => "failed",
            "verify" => "verification_failed",
            "rollback" => "failed",
            _ => "failed",
        };
        execute(
            &tx,
            "UPDATE operation_plans SET status=$3,last_error=$4,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![lease.tenant_id.into(), active.plan.id.into(), plan_status.into(), safe_message.clone().into()],
        ).await?;
    }
    let ownership_generations: Vec<JobRunOwnerGeneration> = fetch_all(
        &tx,
        "SELECT resource_id,ownership_generation FROM resource_execution_ownerships \
         WHERE tenant_id=$1 AND job_id=$2 AND job_attempt_number=$3 AND job_generation=$4 \
           AND job_lease_owner=$5 AND ( \
             (owner_kind='operation' AND operation_run_id=$6) OR \
             (owner_kind='job' AND work_plan_id=(SELECT work_plan_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2) \
               AND task_id=(SELECT task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2))) \
         ORDER BY resource_id",
        vec![lease.tenant_id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), lease.lease_owner.into(), active.id.into()],
    ).await?;
    if ownership_generations.len() != active.resource_ids.len() {
        return Err(OperationsError::Conflict(
            "Job-linked Operation failure did not preserve the complete Resource fencing generation set",
        ));
    }
    let action = if state.external_started {
        "operations.job_run_indeterminate"
    } else {
        "operations.job_run_failed"
    };
    let event_type = if state.external_started {
        "job.operations_indeterminate"
    } else {
        "job.operations_phase_failed"
    };
    let payload = json!({
        "job_id": lease.job_id,
        "attempt_number": lease.attempt_number,
        "job_generation": lease.generation,
        "plan_id": active.plan.id,
        "run_id": active.id,
        "phase": phase,
        "reason": safe_message,
        "external_started": state.external_started,
        "resource_ownership_retained": state.external_started,
        "resource_ids": active.resource_ids,
        "resource_ownership_generations": ownership_generations.iter().map(|row| json!({
            "resource_id": row.resource_id,
            "generation": row.ownership_generation,
        })).collect::<Vec<_>>(),
    });
    auth::append_audit(
        &tx,
        lease.tenant_id,
        None,
        active.resource_ids.first().copied(),
        action,
        payload.clone(),
    )
    .await?;
    crate::jobs::append_outbox_event(
        &tx,
        lease.tenant_id,
        &format!("job:{}:operations-phase-failed:{}", lease.job_id, active.id),
        event_type,
        "job",
        lease.job_id,
        payload,
    )
    .await
    .map_err(|_| OperationsError::Conflict("could not persist the Job Operations failure event"))?;
    tx.commit().await?;
    Ok(state.external_started)
}

#[derive(FromQueryResult)]
struct RunFailureState {
    external_started: bool,
}

async fn record_run_result(
    db: &DatabaseConnection,
    active: &ActiveRun,
    result: JsonValue,
) -> Result<(), OperationsError> {
    if let Some(job_lease) = active.job_lease.as_ref() {
        let tx = db.begin().await?;
        lock_current_job_run(&tx, active, job_lease, true).await?;
        let updated = execute(
            &tx,
            "UPDATE operation_runs SET result=result||$6 WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 \
             AND status='running' AND lease_owner=$4 AND lease_generation=$5 \
             AND lease_until>clock_timestamp() AND execution_origin='job' \
             AND job_id=$7 AND job_attempt_number=$8 AND job_generation=$9",
            vec![active.plan.tenant_id.into(), active.plan.id.into(), active.id.into(), active.lease_owner.into(), active.lease_generation.into(), result.into(), job_lease.job_id.into(), job_lease.attempt_number.into(), job_lease.generation.into()],
        ).await?;
        if updated.rows_affected() != 1 {
            return Err(OperationsError::Conflict(
                "Job-linked Operation Run lease was lost before its result could be persisted",
            ));
        }
        tx.commit().await?;
        return Ok(());
    }
    let updated = execute(
        db,
        "UPDATE operation_runs SET result = result || $6 WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running' AND lease_owner=$4 AND lease_generation=$5 AND lease_until>clock_timestamp()",
        vec![active.plan.tenant_id.into(),active.plan.id.into(),active.id.into(),active.lease_owner.into(),active.lease_generation.into(),result.into()],
    )
    .await?;
    if updated.rows_affected() != 1 {
        return Err(OperationsError::Conflict(
            "Operation Run lease was lost before its result could be persisted",
        ));
    }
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

async fn set_plan_last_error(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    error: &str,
) -> Result<(), OperationsError> {
    let safe_message: String = error.chars().take(4000).collect();
    execute(
        db,
        "UPDATE operation_plans SET last_error=$3,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(),plan_id.into(),safe_message.into()],
    ).await?;
    Ok(())
}

async fn release_locks(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
) -> Result<(), OperationsError> {
    execute(db, "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3 AND state='active'", vec![tenant_id.into(), plan_id.into(), run_id.into()]).await?;
    Ok(())
}

#[derive(FromQueryResult)]
struct ExpiredRunCandidate {
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
}

#[derive(FromQueryResult)]
struct LockedRunLease {
    status: String,
    phase: String,
    lease_owner: Option<Uuid>,
    lease_generation: Option<i64>,
    lease_until: Option<DateTime<Utc>>,
    external_started: bool,
}

#[derive(FromQueryResult)]
struct CountRows {
    count: i64,
}

#[derive(FromQueryResult)]
struct RunResolutionGuard {
    plan_id: Uuid,
    phase: String,
    status: String,
    execution_origin: String,
    job_id: Option<Uuid>,
    lease_generation: Option<i64>,
}

pub async fn operation_run_resource_ids(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    run_id: Uuid,
) -> Result<Vec<Uuid>, OperationsError> {
    let run: Option<RunResolutionGuard> = fetch_one(
        db,
        "SELECT plan_id,phase,status,execution_origin,job_id,lease_generation FROM operation_runs WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(),run_id.into()],
    ).await?;
    let Some(run) = run else {
        return Err(OperationsError::NotFound);
    };
    let resources: Vec<PlanResourceId> = fetch_all(
        db,
        "SELECT resource_id FROM operation_plan_resources WHERE tenant_id=$1 AND plan_id=$2 ORDER BY resource_id",
        vec![tenant_id.into(),run.plan_id.into()],
    ).await?;
    Ok(resources.into_iter().map(|row| row.resource_id).collect())
}

pub async fn list_operation_run_resolutions(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    run_id: Uuid,
) -> Result<Vec<OperationRunResolution>, OperationsError> {
    let exists: Option<Exists> = fetch_one(
        db,
        "SELECT EXISTS(SELECT 1 FROM operation_runs WHERE tenant_id=$1 AND id=$2) AS exists",
        vec![tenant_id.into(), run_id.into()],
    )
    .await?;
    if !exists.is_some_and(|row| row.exists) {
        return Err(OperationsError::NotFound);
    }
    Ok(fetch_all(
        db,
        "SELECT id,run_id,actor_principal_id,decision,rationale,evidence,created_at FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$2 ORDER BY created_at,id",
        vec![tenant_id.into(),run_id.into()],
    ).await?)
}

pub async fn resolve_indeterminate_run(
    db: &DatabaseConnection,
    context: &auth::AuthContext,
    run_id: Uuid,
    mut input: ResolveOperationRun,
) -> Result<OperationRun, OperationsError> {
    input.decision = input.decision.trim().to_owned();
    input.rationale = input.rationale.trim().to_owned();
    if !matches!(
        input.decision.as_str(),
        "confirmed_succeeded" | "confirmed_failed" | "confirmed_not_applied"
    ) {
        return Err(OperationsError::Invalid(
            "decision must be confirmed_succeeded, confirmed_failed, or confirmed_not_applied",
        ));
    }
    if input.rationale.is_empty() || input.rationale.chars().count() > 2000 {
        return Err(OperationsError::Invalid(
            "rationale is required and must be at most 2000 characters",
        ));
    }
    if !input.evidence.is_object() || input.evidence == json!({}) {
        return Err(OperationsError::Invalid(
            "evidence must be a non-empty JSON object",
        ));
    }
    if serde_json::to_vec(&input.evidence).map_or(true, |bytes| bytes.len() > 64 * 1024) {
        return Err(OperationsError::Invalid("evidence must be at most 64 KiB"));
    }
    if crate::jobs::contains_sensitive_key(&input.evidence) {
        return Err(OperationsError::Invalid(
            "evidence must not contain credentials, tokens, passwords or private keys",
        ));
    }

    let tx = db.begin().await?;
    let initial: Option<RunResolutionGuard> = fetch_one(
        &tx,
        "SELECT plan_id,phase,status,execution_origin,job_id,lease_generation FROM operation_runs WHERE tenant_id=$1 AND id=$2",
        vec![context.tenant_id.into(),run_id.into()],
    ).await?;
    let Some(initial) = initial else {
        return Err(OperationsError::NotFound);
    };
    let plan_guard: Option<PlanRunGuard> = fetch_one(
        &tx,
        "SELECT id FROM operation_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![context.tenant_id.into(), initial.plan_id.into()],
    )
    .await?;
    if plan_guard.is_none() {
        return Err(OperationsError::NotFound);
    }
    let resource_rows: Vec<PlanResourceId> = fetch_all(
        &tx,
        "SELECT resource_id FROM operation_plan_resources WHERE tenant_id=$1 AND plan_id=$2 ORDER BY resource_id",
        vec![context.tenant_id.into(),initial.plan_id.into()],
    ).await?;
    let resource_ids = resource_rows
        .into_iter()
        .map(|row| row.resource_id)
        .collect::<Vec<_>>();
    lock_resources(&tx, context.tenant_id, &resource_ids).await?;
    let current: Option<RunResolutionGuard> = fetch_one(
        &tx,
        "SELECT plan_id,phase,status,execution_origin,job_id,lease_generation FROM operation_runs WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![context.tenant_id.into(),run_id.into()],
    ).await?;
    let Some(current) = current else {
        return Err(OperationsError::NotFound);
    };
    if current.status != "indeterminate" {
        return Err(OperationsError::Conflict(
            "only an Indeterminate Operation Run can be resolved",
        ));
    }
    if current.execution_origin != "direct" || current.job_id.is_some() {
        return Err(OperationsError::Conflict(
            "this Operation Run belongs to a Job; resolve it through the Job recovery workflow",
        ));
    }
    for resource_id in &resource_ids {
        if !auth::authorize(&tx, context, "operations:resolve", Some(*resource_id)).await? {
            return Err(OperationsError::PermissionDenied);
        }
    }
    crate::protection::ensure_action_allowed(
        &tx,
        context.tenant_id,
        &resource_ids,
        "operations:resolve",
    )
    .await?;
    current.lease_generation.ok_or(OperationsError::Conflict(
        "Indeterminate Operation Run has no lease generation",
    ))?;
    let owned: Option<CountRows> = fetch_one(
        &tx,
        "SELECT count(*) AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2 AND state='indeterminate'",
        vec![context.tenant_id.into(),run_id.into()],
    ).await?;
    if owned.map(|row| row.count).unwrap_or_default() as usize != resource_ids.len() {
        return Err(OperationsError::Conflict(
            "the complete Indeterminate Resource ownership set could not be verified; resolution is blocked",
        ));
    }

    let resolution_id = Uuid::new_v4();
    execute(
        &tx,
        "INSERT INTO operation_run_resolutions (id,tenant_id,run_id,actor_principal_id,decision,rationale,evidence) VALUES ($1,$2,$3,$4,$5,$6,$7)",
        vec![resolution_id.into(),context.tenant_id.into(),run_id.into(),context.principal_id.into(),input.decision.clone().into(),input.rationale.clone().into(),input.evidence.clone().into()],
    ).await?;
    let resolved_status = if input.decision == "confirmed_succeeded" {
        "succeeded"
    } else {
        "failed"
    };
    let summary = format!(
        "Human resolution: {}",
        input.rationale.chars().take(1800).collect::<String>()
    );
    execute(
        &tx,
        "UPDATE operation_runs SET status=$3,summary=$4,error=CASE WHEN $3='failed' THEN $4 ELSE NULL END, \
                result=result||jsonb_build_object('human_resolution',jsonb_build_object('id',$5,'decision',$6,'evidence',$7)),completed_at=clock_timestamp() \
         WHERE tenant_id=$1 AND id=$2 AND status='indeterminate'",
        vec![context.tenant_id.into(),run_id.into(),resolved_status.into(),summary.into(),resolution_id.into(),input.decision.clone().into(),input.evidence.clone().into()],
    ).await?;
    let released = execute(
        &tx,
        "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2 AND state='indeterminate'",
        vec![context.tenant_id.into(),run_id.into()],
    ).await?;
    if released.rows_affected() as usize != resource_ids.len() {
        return Err(OperationsError::Conflict(
            "the complete Resource ownership set changed during resolution",
        ));
    }
    let plan_status = match (current.phase.as_str(), input.decision.as_str()) {
        ("apply", "confirmed_succeeded") => "applied",
        ("apply", _) => "failed",
        ("verify", "confirmed_succeeded") => "verified",
        ("verify", _) => "verification_failed",
        ("rollback", "confirmed_succeeded") => "rolled_back",
        ("rollback", _) => "failed",
        _ => "failed",
    };
    execute(
        &tx,
        "UPDATE operation_plans SET status=$3,last_error=CASE WHEN $3 IN ('failed','verification_failed') THEN $4 ELSE NULL END,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
        vec![context.tenant_id.into(),current.plan_id.into(),plan_status.into(),input.rationale.clone().into()],
    ).await?;
    auth::append_audit(
        &tx,
        context.tenant_id,
        Some(context.principal_id),
        resource_ids.first().copied(),
        "operations.run_indeterminate_resolved",
        json!({"plan_id":current.plan_id,"run_id":run_id,"resolution_id":resolution_id,"decision":input.decision,"rationale":input.rationale,"evidence":input.evidence,"resource_count":resource_ids.len()}),
    ).await?;
    tx.commit().await?;
    get_run(db, context.tenant_id, current.plan_id, run_id).await
}

/// Reconcile expired direct Operations leases. Each Core may run this worker;
/// PostgreSQL plan-row locks and SKIP LOCKED coordinate the work across nodes.
pub async fn recover_expired_runs(db: &DatabaseConnection) -> Result<usize, OperationsError> {
    let tx = db.begin().await?;
    let candidates: Vec<ExpiredRunCandidate> = fetch_all(
        &tx,
        "SELECT plan.tenant_id,plan.id AS plan_id,run.id AS run_id \
         FROM operation_plans plan \
         JOIN operation_runs run ON run.tenant_id=plan.tenant_id AND run.plan_id=plan.id \
         WHERE run.status='running' AND run.execution_origin='direct' \
           AND run.lease_until<=clock_timestamp() \
         ORDER BY plan.tenant_id,plan.id,run.lease_until,run.id \
         LIMIT 32 FOR UPDATE OF plan SKIP LOCKED",
        vec![],
    )
    .await?;
    let mut recovered = 0;
    for candidate in candidates {
        let resource_rows: Vec<PlanResourceId> = fetch_all(
            &tx,
            "SELECT resource_id FROM operation_plan_resources WHERE tenant_id=$1 AND plan_id=$2 ORDER BY resource_id",
            vec![candidate.tenant_id.into(),candidate.plan_id.into()],
        ).await?;
        let resource_ids = resource_rows
            .into_iter()
            .map(|row| row.resource_id)
            .collect::<Vec<_>>();
        lock_resources(&tx, candidate.tenant_id, &resource_ids).await?;

        let lease: Option<LockedRunLease> = fetch_one(
            &tx,
            "SELECT status,phase,lease_owner,lease_generation,lease_until,external_started_at IS NOT NULL AS external_started FROM operation_runs \
             WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 FOR UPDATE",
            vec![
                candidate.tenant_id.into(),
                candidate.plan_id.into(),
                candidate.run_id.into(),
            ],
        )
        .await?;
        let Some(lease) = lease else { continue };
        if lease.status != "running" || lease.lease_until.is_none_or(|until| until > Utc::now()) {
            continue;
        }
        let (Some(lease_owner), Some(lease_generation)) =
            (lease.lease_owner, lease.lease_generation)
        else {
            return Err(OperationsError::Conflict(
                "expired Operation Run has incomplete lease fencing metadata",
            ));
        };

        let (recovery_status, audit_event, recovery_reason, owned_count) = if lease.external_started
        {
            let marked = execute(
                    &tx,
                    "UPDATE operation_runs SET status='indeterminate',lease_owner=NULL,lease_until=NULL, \
                            error=COALESCE(error,'Operation Run lease expired after the external boundary; reconciliation is required') \
                     WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running' \
                       AND lease_owner=$4 AND lease_generation=$5 AND lease_until<=clock_timestamp() \
                       AND external_started_at IS NOT NULL",
                    vec![candidate.tenant_id.into(),candidate.plan_id.into(),candidate.run_id.into(),lease_owner.into(),lease_generation.into()],
                ).await?;
            if marked.rows_affected() != 1 {
                continue;
            }

            // Repair missing Registry rows only where no other owner exists.
            // A conflicting owner remains untouched and the Run stays fenced.
            for resource_id in &resource_ids {
                execute(
                        &tx,
                        "INSERT INTO resource_execution_ownerships \
                         (tenant_id,resource_id,owner_kind,operation_plan_id,operation_run_id,ownership_generation,state,acquired_at,heartbeat_at,lease_expires_at) \
                         SELECT $1,$2,'operation',$3,$4,resource_execution_next_generation($1,$2),'indeterminate',clock_timestamp(),clock_timestamp(),'infinity'::timestamptz \
                         WHERE NOT EXISTS (SELECT 1 FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2) \
                         ON CONFLICT (tenant_id,resource_id) DO NOTHING",
                        vec![candidate.tenant_id.into(),(*resource_id).into(),candidate.plan_id.into(),candidate.run_id.into()],
                    ).await?;
            }
            execute(
                    &tx,
                    "UPDATE resource_execution_ownerships SET state='indeterminate',lease_expires_at='infinity'::timestamptz,heartbeat_at=clock_timestamp() \
                     WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2",
                    vec![candidate.tenant_id.into(),candidate.run_id.into()],
                ).await?;
            execute(
                    &tx,
                    "UPDATE operation_plans SET last_error=COALESCE(last_error,'Operation Run lease expired after the external boundary; reconciliation is required'),updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
                    vec![candidate.tenant_id.into(),candidate.plan_id.into()],
                ).await?;
            let owned: Option<CountRows> = fetch_one(
                    &tx,
                    "SELECT count(*) AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2 AND state='indeterminate'",
                    vec![candidate.tenant_id.into(),candidate.run_id.into()],
                ).await?;
            (
                "indeterminate",
                "operations.run_indeterminate_recovered",
                "operation_run_lease_expired_after_external_start",
                owned.map(|row| row.count).unwrap_or_default(),
            )
        } else {
            // The adapter boundary is committed before any Adapter call.
            // An expired Run without that marker is known not to have
            // changed an external system, so it can fail and release its
            // own active Resource rows without human reconciliation.
            let marked = execute(
                    &tx,
                    "UPDATE operation_runs SET status='failed',completed_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL, \
                            error=COALESCE(error,'Operation Run lease expired before Adapter execution; no external operation was started') \
                     WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running' \
                       AND lease_owner=$4 AND lease_generation=$5 AND lease_until<=clock_timestamp() \
                       AND external_started_at IS NULL",
                    vec![candidate.tenant_id.into(),candidate.plan_id.into(),candidate.run_id.into(),lease_owner.into(),lease_generation.into()],
                ).await?;
            if marked.rows_affected() != 1 {
                continue;
            }
            let released = execute(
                    &tx,
                    "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3 AND state='active'",
                    vec![candidate.tenant_id.into(),candidate.plan_id.into(),candidate.run_id.into()],
                ).await?;
            execute(
                    &tx,
                    "UPDATE operation_plans SET status=CASE WHEN $3='apply' THEN 'failed' WHEN $3='verify' THEN 'verification_failed' ELSE status END,last_error='Operation Run lease expired before Adapter execution; no external operation was started',updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
                    vec![candidate.tenant_id.into(),candidate.plan_id.into(),lease.phase.clone().into()],
                ).await?;
            (
                "failed",
                "operations.run_failed_recovered",
                "operation_run_lease_expired_before_external_start",
                released.rows_affected() as i64,
            )
        };

        auth::append_audit(
            &tx,
            candidate.tenant_id,
            None,
            resource_ids.first().copied(),
            audit_event,
            json!({
                "plan_id":candidate.plan_id,
                "run_id":candidate.run_id,
                "lease_generation":lease_generation,
                "expected_resource_count":resource_ids.len(),
                "recovered_resource_count":owned_count,
                "ownership_complete":lease.external_started && owned_count as usize==resource_ids.len(),
                "resulting_status":recovery_status,
                "external_started":lease.external_started,
                "reason":recovery_reason
            }),
        )
        .await?;
        recovered += 1;
    }
    tx.commit().await?;
    Ok(recovered)
}

pub async fn run_recovery_worker(
    db: DatabaseConnection,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut interval = tokio::time::interval(StdDuration::from_secs(15));
    loop {
        tokio::select! {
            _ = interval.tick() => {
                match recover_expired_runs(&db).await {
                    Ok(count) if count > 0 => tracing::warn!(count, "recovered expired Operation Runs as Indeterminate"),
                    Ok(_) => {}
                    Err(error) => warn!(%error, "Operation Run recovery pass failed; it will retry"),
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() { break; }
            }
        }
    }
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

async fn ensure_resource_unowned(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_ids: &[Uuid],
) -> Result<(), OperationsError> {
    for resource_id in resource_ids {
        let active: Option<Exists> = fetch_one(
            db,
            "SELECT EXISTS(SELECT 1 FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2) AS exists",
            vec![tenant_id.into(), (*resource_id).into()],
        )
        .await?;
        if active.is_some_and(|row| row.exists) {
            return Err(OperationsError::Conflict(
                "another execution currently owns or fences one of these Resources; Operations can start after it is reconciled",
            ));
        }
    }
    Ok(())
}

async fn lock_resources(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_ids: &[Uuid],
) -> Result<(), OperationsError> {
    let mut ordered = resource_ids.to_vec();
    ordered.sort_unstable();
    ordered.dedup();
    for resource_id in &ordered {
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
    lease_owner: Uuid,
    lease_generation: i64,
    resource_count: usize,
) -> LockHeartbeat {
    LockHeartbeat(tokio::spawn(async move {
        loop {
            tokio::time::sleep(StdDuration::from_secs(60)).await;
            let renewal = async {
                let tx = db.begin().await?;
                let run = execute(
                    &tx,
                    "UPDATE operation_runs SET lease_until=clock_timestamp()+interval '15 minutes' \
                     WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running' \
                       AND lease_owner=$4 AND lease_generation=$5 AND lease_until>clock_timestamp()",
                    vec![tenant_id.into(),plan_id.into(),run_id.into(),lease_owner.into(),lease_generation.into()],
                ).await?;
                if run.rows_affected() != 1 {
                    tx.rollback().await?;
                    return Ok::<bool, DbErr>(false);
                }
                let ownership = execute(
                    &tx,
                    "UPDATE resource_execution_ownerships SET lease_expires_at=clock_timestamp()+interval '15 minutes',heartbeat_at=clock_timestamp() \
                     WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3 \
                       AND state='active' AND lease_expires_at>clock_timestamp()",
                    vec![tenant_id.into(),plan_id.into(),run_id.into()],
                ).await?;
                if ownership.rows_affected() as usize != resource_count {
                    tx.rollback().await?;
                    return Ok(false);
                }
                tx.commit().await?;
                Ok(true)
            }.await;
            match renewal {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    warn!(%error, %plan_id, %run_id, "could not renew Operation Run and Resource ownership leases");
                    break;
                }
            }
        }
    }))
}

async fn ensure_action_allowed(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_ids: &[Uuid],
    action: &str,
) -> Result<(), OperationsError> {
    crate::protection::ensure_action_allowed(db, tenant_id, resource_ids, action).await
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
