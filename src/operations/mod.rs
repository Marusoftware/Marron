//! Safe, tenant-scoped Plan / Preview / Apply / Verify operations.
//!
//! Network configuration is only changed through the shared Adapter Registry.
//! This module owns workflow records, approvals, resource protections, leases,
//! and audit events; it never shells out to a device or invents adapter results.

pub mod adapter;
pub mod adapter_bridge;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration as StdDuration;

use chrono::{DateTime, Utc};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DbErr, EntityTrait, FromQueryResult,
    QueryFilter, QueryOrder, QuerySelect, Statement, TransactionTrait, Value,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use sha2::{Digest, Sha256};
use tokio::task::JoinHandle;
use tracing::warn;
use uuid::Uuid;

use crate::{
    adapters::DeviceCommandFence,
    auth,
    entities::{
        device_observation, device_snapshot, discovery_authorization, resource_desired_state,
        resource_reconciliation,
    },
    operations::adapter::*,
    static_route::StaticRoutePlan,
};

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
    pub reconciliation_id: Option<Uuid>,
    pub reconciliation_binding: Option<JsonValue>,
    pub adapter_authorizations: JsonValue,
    pub adapter_preview: JsonValue,
    pub capabilities: JsonValue,
    pub validation: JsonValue,
    pub impact: JsonValue,
    pub preconditions: JsonValue,
    pub plan_digest: Option<String>,
    pub preview_id: Option<Uuid>,
    pub preview_revision: i64,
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
    pub preview_id: Uuid,
    pub preview_revision: i64,
    pub expires_at: DateTime<Utc>,
    pub invalidated_at: Option<DateTime<Utc>>,
    pub invalidation_reason: Option<String>,
    pub currently_valid: bool,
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

fn job_operation_phase_continues_after_cancellation(phase: &str) -> bool {
    matches!(phase, "verify" | "rollback")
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
    let tx = db.begin().await?;
    let id = create_plan_in(&tx, tenant_id, principal_id, input, None).await?;
    tx.commit().await?;
    get_plan(db, tenant_id, id).await
}

/// Insert a typed Operations Plan into a caller-owned transaction. Reconciliation
/// uses this to commit Plan creation and the Reconciliation link atomically.
pub(crate) async fn create_plan_in(
    tx: &sea_orm::DatabaseTransaction,
    tenant_id: Uuid,
    principal_id: Uuid,
    input: CreatePlan,
    reconciliation_binding: Option<(Uuid, JsonValue)>,
) -> Result<Uuid, OperationsError> {
    let input = validate_create_plan(input)?;
    if reconciliation_binding
        .as_ref()
        .is_some_and(|(reconciliation_id, binding)| {
            !binding.is_object()
                || binding.get("reconciliation_id") != Some(&json!(reconciliation_id))
        })
    {
        return Err(OperationsError::Invalid(
            "Reconciliation Plan provenance must be an object bound to its Reconciliation",
        ));
    }
    ensure_resources(tx, tenant_id, &input.resource_ids).await?;
    lock_resources(tx, tenant_id, &input.resource_ids).await?;
    ensure_action_allowed(tx, tenant_id, &input.resource_ids, "operations:plan").await?;
    let id = Uuid::new_v4();
    execute(
        tx,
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
    if let Some((reconciliation_id, binding)) = reconciliation_binding.as_ref() {
        let binding_update = execute(
            tx,
            "UPDATE operation_plans SET reconciliation_id = $3, reconciliation_binding = $4 \
             WHERE tenant_id = $1 AND id = $2 AND reconciliation_id IS NULL",
            vec![
                tenant_id.into(),
                id.into(),
                (*reconciliation_id).into(),
                binding.clone().into(),
            ],
        )
        .await?;
        if binding_update.rows_affected() != 1 {
            return Err(OperationsError::Conflict(
                "Reconciliation Plan provenance could not be attached exactly once",
            ));
        }
    }
    for resource_id in &input.resource_ids {
        execute(
            tx,
            "INSERT INTO operation_plan_resources (tenant_id, plan_id, resource_id) VALUES ($1, $2, $3)",
            vec![tenant_id.into(), id.into(), (*resource_id).into()],
        )
        .await?;
    }
    auth::append_audit(
        tx,
        tenant_id,
        Some(principal_id),
        input.resource_ids.first().copied(),
        "operations.plan_created",
        json!({
            "plan_id": id,
            "operation": input.operation,
            "resources": input.resource_ids,
            "reconciliation_id": reconciliation_binding.as_ref().map(|(id, _)| *id),
        }),
    )
    .await?;
    Ok(id)
}

pub async fn preview_plan(
    db: &DatabaseConnection,
    registry: &dyn OperationsAdapterBridge,
    tenant_id: Uuid,
    principal_id: Uuid,
    plan_id: Uuid,
) -> Result<PlanDetails, OperationsError> {
    let details = get_plan(db, tenant_id, plan_id).await?;
    validate_reconciliation_mtu_evidence(db, &details, true).await?;
    let authorization_ids: BTreeMap<Uuid, Uuid> =
        serde_json::from_value(details.plan.adapter_authorizations.clone()).map_err(|_| {
            OperationsError::Conflict("the saved Discovery authorization mapping is invalid")
        })?;
    let authorization_snapshot = authorization_target_snapshot(
        db,
        tenant_id,
        &details.plan.adapter_id,
        true,
        &details.resource_ids,
        &authorization_ids,
    )
    .await?;
    validate_bridge_vlan_inventory_binding(db, &details, &authorization_snapshot.targets, false)
        .await?;
    validate_static_route_inventory_binding(db, &details, &authorization_snapshot.targets, false)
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
        true,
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
    let approval_required = details.plan.reconciliation_id.is_some()
        || matches!(adapter_plan.risk_level.as_str(), "high" | "critical")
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
    let configuration_persistence = if matches!(
        details
            .plan
            .desired_state
            .get("action")
            .and_then(JsonValue::as_str),
        Some("add_static_route" | "remove_static_route")
    ) {
        Some(json!({
            "supported": false,
            "scope": "runtime_only",
            "backend": "iproute2",
            "persistent_configuration_changed": false
        }))
    } else {
        None
    };
    let capabilities = json!({ "adapter_id": capability_report.adapter_id, "available": capability_report.capabilities });
    let validation = serde_json::to_value(&adapter_plan.validation)
        .map_err(|_| OperationsError::Invalid("could not serialize validation results"))?;
    let impact = serde_json::to_value(&adapter_plan.impact)
        .map_err(|_| OperationsError::Invalid("could not serialize impact analysis"))?;
    let tx = db.begin().await?;
    let update_guard: Option<PlanUpdateGuard> = fetch_one(
        &tx,
        "SELECT status, plan_digest, preview_revision FROM operation_plans \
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
    validate_reconciliation_mtu_evidence(&tx, &details, true).await?;
    if details.plan.reconciliation_id.is_some() {
        authorize_human_principal(
            &tx,
            tenant_id,
            principal_id,
            "operations:plan",
            &details.resource_ids,
        )
        .await?;
    }
    let committed_authorization_snapshot = authorization_target_snapshot(
        &tx,
        tenant_id,
        &details.plan.adapter_id,
        true,
        &details.resource_ids,
        &request.authorization_ids,
    )
    .await?;
    if committed_authorization_snapshot.fingerprints != authorization_snapshot.fingerprints {
        return Err(OperationsError::Conflict(
            "a Discovery authorization changed while Preview was being committed; request a fresh Preview",
        ));
    }
    let preview_id = Uuid::new_v4();
    let preview_revision = update_guard
        .preview_revision
        .checked_add(1)
        .ok_or(OperationsError::Conflict("Preview revision overflow"))?;
    let expiry: PreviewExpiry = fetch_one(
        &tx,
        "SELECT clock_timestamp() + interval '30 minutes' AS expires_at",
        vec![],
    )
    .await?
    .ok_or(OperationsError::Conflict(
        "could not establish Preview expiry",
    ))?;
    let mut digest_plan = details.plan.clone();
    digest_plan.risk_level = adapter_plan.risk_level.clone();
    digest_plan.backup_supported = backup_supported;
    digest_plan.rollback_supported = rollback_supported;
    digest_plan.management_connection_risk = management_connection_risk;
    digest_plan.approval_required = approval_required;
    digest_plan.preview_id = Some(preview_id);
    digest_plan.preview_revision = preview_revision;
    digest_plan.expires_at = Some(expiry.expires_at);
    let digest = plan_digest(
        &digest_plan,
        &details.resource_ids,
        &adapter_preview,
        &capabilities,
        &preconditions,
    )?
    .to_lowercase();
    invalidate_plan_approvals_in(
        &tx,
        tenant_id,
        plan_id,
        ApprovalInvalidation {
            actor_principal_id: Some(principal_id),
            resource_id: details.resource_ids.first().copied(),
            reason: "preview_refreshed",
            replacement_preview_id: Some(preview_id),
            replacement_preview_revision: preview_revision,
        },
    )
    .await?;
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
         approval_required = $14, preview_id = $15, preview_revision = $16, \
         last_error = NULL, expires_at = $17, updated_at = clock_timestamp() \
         WHERE tenant_id = $1 AND id = $2",
        vec![
            tenant_id.into(),
            plan_id.into(),
            status.into(),
            adapter_preview.into(),
            capabilities.into(),
            validation.into(),
            impact.into(),
            preconditions.into(),
            digest.clone().into(),
            adapter_plan.risk_level.clone().into(),
            backup_supported.into(),
            rollback_supported.into(),
            management_connection_risk.into(),
            approval_required.into(),
            preview_id.into(),
            preview_revision.into(),
            expiry.expires_at.into(),
        ],
    )
    .await?;
    let mut audit_metadata = json!({
        "plan_id": plan_id,
        "plan_digest": digest,
        "preview_id": preview_id,
        "preview_revision": preview_revision,
        "expires_at": expiry.expires_at,
        "risk_level": adapter_plan.risk_level,
    });
    let mut outbox_payload = json!({
        "plan_id": plan_id,
        "plan_digest": digest,
        "preview_id": preview_id,
        "preview_revision": preview_revision,
        "expires_at": expiry.expires_at,
        "approval_required": approval_required,
    });
    if let Some(configuration_persistence) = configuration_persistence {
        audit_metadata["configuration_persistence"] = configuration_persistence.clone();
        outbox_payload["configuration_persistence"] = configuration_persistence;
    }
    auth::append_audit(
        &tx,
        tenant_id,
        Some(principal_id),
        details.resource_ids.first().copied(),
        "operations.plan_previewed",
        audit_metadata,
    )
    .await?;
    crate::jobs::append_outbox_event(
        &tx,
        tenant_id,
        &format!("operation-plan:{plan_id}:preview:{preview_id}:{preview_revision}"),
        "operations.plan_previewed",
        "operation_plan",
        plan_id,
        outbox_payload,
    )
    .await
    .map_err(|_| OperationsError::Conflict("could not persist Preview Outbox event"))?;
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
        "SELECT * FROM operation_plans WHERE tenant_id = $1 AND id = $2",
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
        "SELECT approval.id, approval.approver_principal_id, approval.plan_digest, \
                approval.preview_id, approval.preview_revision, approval.expires_at, \
                approval.invalidated_at, approval.invalidation_reason, approval.decision, \
                approval.comment, approval.created_at, \
                (approval.decision = 'approved' AND approval.invalidated_at IS NULL \
                 AND approval.expires_at > clock_timestamp() \
                 AND plan.expires_at > clock_timestamp() \
                 AND approval.expires_at <= plan.expires_at \
                 AND approval.preview_id = plan.preview_id \
                 AND approval.preview_revision = plan.preview_revision \
                 AND approval.plan_digest = plan.plan_digest) AS currently_valid \
         FROM operation_approvals approval JOIN operation_plans plan \
           ON plan.tenant_id = approval.tenant_id AND plan.id = approval.plan_id \
         WHERE approval.tenant_id = $1 AND approval.plan_id = $2 \
         ORDER BY approval.created_at, approval.id",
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
    let mut details = PlanDetails {
        plan,
        resource_ids,
        steps,
        approvals,
        runs,
        warnings,
    };
    if details.plan.reconciliation_id.is_some()
        && details
            .approvals
            .iter()
            .any(|approval| approval.currently_valid)
    {
        let plan_current = reconciliation_approval_plan_is_current(db, &details).await?;
        let mut approval_validity = Vec::with_capacity(details.approvals.len());
        for approval in &details.approvals {
            if !approval.currently_valid || !plan_current {
                approval_validity.push(false);
                continue;
            }
            match validate_reconciliation_approval_authority(db, &details, approval, false).await {
                Ok(()) => approval_validity.push(true),
                Err(error) if is_approval_state_failure(&error) => approval_validity.push(false),
                Err(error) => return Err(error),
            }
        }
        for (approval, currently_valid) in details.approvals.iter_mut().zip(approval_validity) {
            approval.currently_valid = currently_valid;
        }
    }
    Ok(details)
}

fn is_approval_state_failure(error: &OperationsError) -> bool {
    matches!(
        error,
        OperationsError::Invalid(_)
            | OperationsError::NotFound
            | OperationsError::PermissionDenied
            | OperationsError::Conflict(_)
            | OperationsError::Protected(_, _)
    )
}

async fn reconciliation_approval_plan_is_current(
    db: &impl ConnectionTrait,
    details: &PlanDetails,
) -> Result<bool, OperationsError> {
    let Some(stored_digest) = details.plan.plan_digest.as_deref() else {
        return Ok(false);
    };
    match plan_digest(
        &details.plan,
        &details.resource_ids,
        &details.plan.adapter_preview,
        &details.plan.capabilities,
        &details.plan.preconditions,
    ) {
        Ok(digest) if digest == stored_digest => {}
        Ok(_) | Err(OperationsError::Invalid(_)) | Err(OperationsError::Conflict(_)) => {
            return Ok(false);
        }
        Err(error) => return Err(error),
    }

    match validate_reconciliation_mtu_evidence(db, details, false).await {
        Ok(()) => {}
        Err(error) if is_approval_state_failure(&error) => return Ok(false),
        Err(error) => return Err(error),
    }

    let authorization_ids: BTreeMap<Uuid, Uuid> =
        match serde_json::from_value(details.plan.adapter_authorizations.clone()) {
            Ok(value) => value,
            Err(_) => return Ok(false),
        };
    let expected_fingerprints: BTreeMap<Uuid, String> = match details
        .plan
        .preconditions
        .get("authorization_target_fingerprints")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
    {
        Ok(Some(value)) => value,
        Ok(None) => BTreeMap::new(),
        Err(_) => return Ok(false),
    };
    let authorization_snapshot = match authorization_target_snapshot_inner(
        db,
        details.plan.tenant_id,
        &details.plan.adapter_id,
        true,
        &details.resource_ids,
        &authorization_ids,
        false,
    )
    .await
    {
        Ok(snapshot) => snapshot,
        Err(error) if is_approval_state_failure(&error) => return Ok(false),
        Err(error) => return Err(error),
    };
    if authorization_snapshot.fingerprints != expected_fingerprints {
        return Ok(false);
    }

    match ensure_action_allowed(
        db,
        details.plan.tenant_id,
        &details.resource_ids,
        "operations:apply",
    )
    .await
    {
        Ok(()) => Ok(true),
        Err(error) if is_approval_state_failure(&error) => Ok(false),
        Err(error) => Err(error),
    }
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
        "SELECT requested_by_principal_id, plan_digest, preview_id, preview_revision, expires_at, status, approval_required \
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
    let Some(preview_id) = plan.preview_id else {
        return Err(OperationsError::Conflict(
            "the Plan has no current Preview identity",
        ));
    };
    let expiry_valid: Option<Exists> = fetch_one(
        &tx,
        "SELECT (expires_at IS NOT NULL AND expires_at>clock_timestamp()) AS exists \
         FROM operation_plans WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    if !expiry_valid.is_some_and(|row| row.exists) {
        return Err(OperationsError::Conflict(
            "the Plan Preview expired; generate a new Preview before approval",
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
    let details = get_plan(&tx, tenant_id, plan_id).await?;
    let calculated_digest = plan_digest(
        &details.plan,
        &details.resource_ids,
        &details.plan.adapter_preview,
        &details.plan.capabilities,
        &details.plan.preconditions,
    )?;
    if calculated_digest != digest
        || details.plan.preview_id != Some(preview_id)
        || details.plan.preview_revision != plan.preview_revision
    {
        return Err(OperationsError::Conflict(
            "the Plan content or Preview identity changed before approval",
        ));
    }
    if details.plan.reconciliation_id.is_some() {
        validate_reconciliation_mtu_evidence(&tx, &details, true).await?;
        let mut principal_ids = [principal_id, plan.requested_by_principal_id];
        principal_ids.sort_unstable();
        for subject_id in principal_ids {
            auth::lock_policy_subject_for_execution(&tx, tenant_id, subject_id).await?;
        }
        authorize_human_principal_without_relocking(
            &tx,
            tenant_id,
            principal_id,
            &["operations:approve"],
            &approval_resource_ids,
        )
        .await?;
        authorize_human_principal_without_relocking(
            &tx,
            tenant_id,
            plan.requested_by_principal_id,
            &["operations:plan"],
            &approval_resource_ids,
        )
        .await?;
    }
    let approval_id = Uuid::new_v4();
    let approval_expiry = plan.expires_at.ok_or(OperationsError::Conflict(
        "the Plan Preview is missing its expiry",
    ))?;
    execute(
        &tx,
        "INSERT INTO operation_approvals \
         (id, tenant_id, plan_id, approver_principal_id, plan_digest, preview_id, preview_revision, expires_at, decision, comment) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        vec![
            approval_id.into(),
            tenant_id.into(),
            plan_id.into(),
            principal_id.into(),
            digest.clone().into(),
            preview_id.into(),
            plan.preview_revision.into(),
            approval_expiry.into(),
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
        json!({
            "plan_id": plan_id,
            "approval_id": approval_id,
            "decision": decision,
            "plan_digest": digest,
            "preview_id": preview_id,
            "preview_revision": plan.preview_revision,
            "expires_at": approval_expiry,
        }),
    )
    .await?;
    crate::jobs::append_outbox_event(
        &tx,
        tenant_id,
        &format!("operation-plan:{plan_id}:approval:{approval_id}"),
        "operations.plan_approval_recorded",
        "operation_plan",
        plan_id,
        json!({
            "plan_id": plan_id,
            "approval_id": approval_id,
            "decision": decision,
            "preview_id": preview_id,
            "preview_revision": plan.preview_revision,
        }),
    )
    .await
    .map_err(|_| OperationsError::Conflict("could not persist Approval Outbox event"))?;
    tx.commit().await?;
    get_plan(db, tenant_id, plan_id).await
}

#[derive(FromQueryResult)]
struct ApprovalPlan {
    requested_by_principal_id: Uuid,
    plan_digest: Option<String>,
    preview_id: Option<Uuid>,
    preview_revision: i64,
    expires_at: Option<DateTime<Utc>>,
    status: String,
    approval_required: bool,
}

#[derive(FromQueryResult)]
struct PlanUpdateGuard {
    status: String,
    plan_digest: Option<String>,
    preview_revision: i64,
}

#[derive(FromQueryResult)]
struct PreviewExpiry {
    expires_at: DateTime<Utc>,
}

#[derive(FromQueryResult)]
struct AuthorizationTargetRow {
    resource_id: Uuid,
    adapter_id: String,
    target: JsonValue,
    enabled: bool,
    read_allowed: bool,
    config_change_allowed: bool,
}

struct AuthorizationTargetSnapshot {
    targets: BTreeMap<Uuid, JsonValue>,
    fingerprints: BTreeMap<Uuid, String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReconciliationMtuBinding {
    pub(crate) reconciliation_id: Uuid,
    pub(crate) reconciliation_revision: i64,
    pub(crate) desired_state_id: Uuid,
    pub(crate) desired_state_version: i64,
    pub(crate) desired_state_digest: String,
    pub(crate) source_drift_id: Uuid,
    pub(crate) source_path: String,
    pub(crate) source_desired_value: JsonValue,
    pub(crate) source_observed_value: JsonValue,
    pub(crate) source_observation_id: Uuid,
    pub(crate) source_snapshot_id: Uuid,
    pub(crate) source_observation_json_pointer: String,
    pub(crate) current_observation_id: Uuid,
    pub(crate) current_snapshot_id: Uuid,
    pub(crate) current_observation_json_pointer: String,
    pub(crate) authorization_id: Uuid,
    pub(crate) authorization_fingerprint: String,
    pub(crate) authorization_revision: DateTime<Utc>,
    pub(crate) interface_id: Uuid,
    pub(crate) interface_name: String,
}

#[derive(FromQueryResult)]
struct DriftMtuEvidence {
    observation_id: Uuid,
    snapshot_id: Uuid,
    path: String,
    desired_value: Option<JsonValue>,
    observed_value: Option<JsonValue>,
}

#[derive(FromQueryResult)]
struct InventoryMtuInterface {
    id: Uuid,
    resource_id: Uuid,
    name: String,
}

#[derive(FromQueryResult)]
struct InventoryBridgeVlanInterface {
    id: Uuid,
    resource_id: Uuid,
    name: String,
    interface_type: String,
    vlan_filtering: bool,
}

#[derive(FromQueryResult)]
struct InventoryBridgeVlanRecord {
    id: Uuid,
}

#[derive(FromQueryResult)]
struct InventoryBridgeMemberRelation {
    id: Uuid,
}

#[derive(FromQueryResult)]
struct InventoryStaticRouteInterface {
    id: Uuid,
    resource_id: Uuid,
    name: String,
    vrf_id: Option<Uuid>,
}

#[derive(FromQueryResult)]
struct InventoryStaticRouteVrf {
    table_id: Option<i64>,
    vrf_domain_id: Uuid,
}

#[derive(FromQueryResult)]
struct InventoryStaticRoutePrefix {
    prefix: String,
    l2_domain_id: Option<Uuid>,
    vrf_id: Option<Uuid>,
    management_state: String,
}

#[derive(FromQueryResult)]
struct InventoryStaticRouteGatewayPrefix {
    prefix: String,
    l2_domain_id: Option<Uuid>,
    vrf_id: Option<Uuid>,
    management_state: String,
    contains_gateway: bool,
}

#[derive(FromQueryResult)]
struct InventoryStaticRouteMembership {
    member: bool,
}

#[derive(FromQueryResult)]
struct InventoryStaticRouteAssignment {
    assigned: bool,
}

#[derive(FromQueryResult)]
struct PrincipalAuthority {
    kind: String,
    is_system_admin: bool,
    disabled: bool,
}

/// Recheck every immutable 3.3-C source and current-state link used by a
/// Reconciliation MTU Plan. Callers run this once before adapter preview and
/// again while holding the Plan / Resource transaction locks before commit.
pub(crate) async fn validate_reconciliation_mtu_evidence(
    db: &impl ConnectionTrait,
    details: &PlanDetails,
    lock_rows: bool,
) -> Result<(), OperationsError> {
    let Some(reconciliation_id) = details.plan.reconciliation_id else {
        if details.plan.reconciliation_binding.is_some() {
            return Err(OperationsError::Conflict(
                "Plan has Reconciliation provenance without a Reconciliation identity",
            ));
        }
        if matches!(
            details
                .plan
                .desired_state
                .get("action")
                .and_then(JsonValue::as_str),
            Some("add_address" | "remove_address")
        ) {
            return Err(OperationsError::Conflict(
                "Interface address mutation requires an IPAM-backed Desired State Reconciliation binding",
            ));
        }
        return Ok(());
    };
    let binding: ReconciliationMtuBinding =
        serde_json::from_value(details.plan.reconciliation_binding.clone().ok_or(
            OperationsError::Conflict("Reconciliation Plan is missing immutable source evidence"),
        )?)
        .map_err(|_| {
            OperationsError::Conflict("Reconciliation Plan source evidence is malformed")
        })?;
    let desired_state = &details.plan.desired_state;
    let action = desired_state.get("action").and_then(JsonValue::as_str);
    let is_mtu = binding.source_path == "/network/mtu";
    let address_cidr = crate::interface_address::cidr_from_desired_state_path(&binding.source_path);
    let shape_valid = if is_mtu {
        desired_state
            .as_object()
            .is_some_and(|object| object.len() == 3)
            && action == Some("set_mtu")
            && desired_state
                .get("mtu")
                .and_then(JsonValue::as_u64)
                .is_some_and(|mtu| (576..=65_535).contains(&mtu))
    } else if let Some(cidr) = address_cidr.as_deref() {
        let desired_address = crate::interface_address::AddressDesiredState::from_value(
            &binding.source_desired_value,
        );
        let observed_address = crate::interface_address::AddressObservedState::from_value(
            &binding.source_observed_value,
        );
        let expected_action = match (desired_address, observed_address) {
            (
                Some(crate::interface_address::AddressDesiredState::Static),
                Some(crate::interface_address::AddressObservedState::Absent),
            ) => Some("add_address"),
            (
                Some(crate::interface_address::AddressDesiredState::Absent),
                Some(crate::interface_address::AddressObservedState::Static),
            ) => Some("remove_address"),
            _ => None,
        };
        expected_action == action
            && desired_state.get("address").and_then(JsonValue::as_str) == Some(cidr)
            && desired_state.as_object().is_some_and(|object| {
                object.len() == if action == Some("add_address") { 4 } else { 3 }
                    && object.keys().all(|key| {
                        ["action", "interface", "address", "scope"].contains(&key.as_str())
                    })
            })
            && (action != Some("add_address")
                || desired_state
                    .get("scope")
                    .and_then(JsonValue::as_str)
                    .is_some_and(|scope| matches!(scope, "global" | "link")))
    } else {
        false
    };
    if binding.reconciliation_id != reconciliation_id
        || details.plan.operation != "configure-interface"
        || details.plan.adapter_id != "linux-native"
        || details.resource_ids.len() != 1
        || !shape_valid
        || desired_state.get("interface").and_then(JsonValue::as_str)
            != Some(binding.interface_name.as_str())
    {
        return Err(OperationsError::Conflict(
            "Reconciliation Preview is outside the typed Linux interface mutation contract",
        ));
    }

    let reconciliation = if lock_rows {
        resource_reconciliation::Entity::find_by_id(reconciliation_id)
            .filter(resource_reconciliation::Column::TenantId.eq(details.plan.tenant_id))
            .lock_exclusive()
            .one(db)
            .await?
    } else {
        resource_reconciliation::Entity::find_by_id(reconciliation_id)
            .filter(resource_reconciliation::Column::TenantId.eq(details.plan.tenant_id))
            .one(db)
            .await?
    }
    .ok_or(OperationsError::Conflict(
        "the source Reconciliation no longer exists",
    ))?;
    let resource_id = details.resource_ids[0];
    let lifecycle_bound = matches!(
        reconciliation.status.as_str(),
        "ready_to_execute" | "executing" | "verification_pending" | "indeterminate"
    ) && reconciliation.revision >= binding.reconciliation_revision
        && reconciliation.work_plan_id.is_some()
        && reconciliation.work_plan_task_id.is_some();
    if reconciliation.resource_id != resource_id
        || reconciliation.plan_id != Some(details.plan.id)
        || !((reconciliation.status == "plan_ready"
            && reconciliation.revision == binding.reconciliation_revision)
            || lifecycle_bound)
        || reconciliation.desired_state_id != binding.desired_state_id
        || reconciliation.desired_state_version != binding.desired_state_version
        || reconciliation.desired_state_digest != binding.desired_state_digest
        || reconciliation.drift_candidate_id != binding.source_drift_id
        || reconciliation.source_path != binding.source_path
        || reconciliation.desired_value != binding.source_desired_value
        || reconciliation.observed_value != binding.source_observed_value
        || reconciliation.source_observation_id != binding.source_observation_id
        || reconciliation.source_snapshot_id != binding.source_snapshot_id
        || reconciliation.discovery_authorization_id != binding.authorization_id
        || reconciliation.authorization_fingerprint != binding.authorization_fingerprint
    {
        return Err(OperationsError::Conflict(
            "Reconciliation revision or immutable source evidence changed after Plan creation",
        ));
    }

    let desired = if lock_rows {
        resource_desired_state::Entity::find_by_id(binding.desired_state_id)
            .filter(resource_desired_state::Column::TenantId.eq(details.plan.tenant_id))
            .filter(resource_desired_state::Column::ResourceId.eq(resource_id))
            .lock_exclusive()
            .one(db)
            .await?
    } else {
        resource_desired_state::Entity::find_by_id(binding.desired_state_id)
            .filter(resource_desired_state::Column::TenantId.eq(details.plan.tenant_id))
            .filter(resource_desired_state::Column::ResourceId.eq(resource_id))
            .one(db)
            .await?
    }
    .ok_or(OperationsError::Conflict(
        "the Plan Desired State no longer exists",
    ))?;
    let desired_digest = crate::reconciliation::digest_json(&desired.state)
        .map_err(|_| OperationsError::Conflict("the current Desired State cannot be digested"))?;
    if desired.id != binding.desired_state_id
        || desired.version != binding.desired_state_version
        || desired_digest != binding.desired_state_digest
        || desired.state != reconciliation.desired_state_snapshot
        || desired.state.pointer(&binding.source_path) != Some(&binding.source_desired_value)
        || (is_mtu
            && desired_state.get("mtu").and_then(JsonValue::as_u64)
                != binding.source_desired_value.as_u64())
    {
        return Err(OperationsError::Conflict(
            "Desired State version or canonical digest changed after Plan creation",
        ));
    }

    let authorization = if lock_rows {
        discovery_authorization::Entity::find_by_id(binding.authorization_id)
            .filter(discovery_authorization::Column::TenantId.eq(details.plan.tenant_id))
            .filter(discovery_authorization::Column::ResourceId.eq(resource_id))
            .lock_exclusive()
            .one(db)
            .await?
    } else {
        discovery_authorization::Entity::find_by_id(binding.authorization_id)
            .filter(discovery_authorization::Column::TenantId.eq(details.plan.tenant_id))
            .filter(discovery_authorization::Column::ResourceId.eq(resource_id))
            .one(db)
            .await?
    }
    .ok_or(OperationsError::Conflict(
        "the source Discovery Authorization no longer exists",
    ))?;
    let authorization_fingerprint =
        crate::reconciliation::authorization_fingerprint(&authorization).map_err(|_| {
            OperationsError::Conflict("the current Authorization cannot be fingerprinted")
        })?;
    if !authorization.enabled
        || !authorization.read_allowed
        || !authorization.config_change_allowed
        || authorization.adapter_id != "linux-native"
        || authorization.updated_at != binding.authorization_revision
        || authorization_fingerprint != binding.authorization_fingerprint
        || authorization
            .target
            .get("interface")
            .and_then(JsonValue::as_str)
            != Some(binding.interface_name.as_str())
        || authorization.target.get("tenant_id") != Some(&json!(details.plan.tenant_id))
        || authorization.target.get("resource_id") != Some(&json!(resource_id))
    {
        return Err(OperationsError::Conflict(
            "Discovery Authorization permission, target, identity, or revision changed",
        ));
    }

    let drift_query = if lock_rows {
        "SELECT observation_id, snapshot_id, path, desired_value, observed_value \
         FROM drift_candidates WHERE tenant_id=$1 AND resource_id=$2 AND id=$3 FOR SHARE"
    } else {
        "SELECT observation_id, snapshot_id, path, desired_value, observed_value \
         FROM drift_candidates WHERE tenant_id=$1 AND resource_id=$2 AND id=$3"
    };
    let drift: Option<DriftMtuEvidence> = fetch_one(
        db,
        drift_query,
        vec![
            details.plan.tenant_id.into(),
            resource_id.into(),
            binding.source_drift_id.into(),
        ],
    )
    .await?;
    let drift = drift.ok_or(OperationsError::Conflict(
        "the source Drift Candidate no longer exists",
    ))?;
    if drift.observation_id != binding.source_observation_id
        || drift.snapshot_id != binding.source_snapshot_id
        || drift.path != binding.source_path
        || drift.desired_value.as_ref() != Some(&binding.source_desired_value)
        || drift.observed_value.as_ref() != Some(&binding.source_observed_value)
    {
        return Err(OperationsError::Conflict(
            "Drift Candidate source identity or values changed after Plan creation",
        ));
    }

    let source_observation = device_observation::Entity::find_by_id(binding.source_observation_id)
        .filter(device_observation::Column::TenantId.eq(details.plan.tenant_id))
        .filter(device_observation::Column::ResourceId.eq(resource_id))
        .one(db)
        .await?
        .ok_or(OperationsError::Conflict(
            "the source Observation is missing",
        ))?;
    let current_observation =
        device_observation::Entity::find_by_id(binding.current_observation_id)
            .filter(device_observation::Column::TenantId.eq(details.plan.tenant_id))
            .filter(device_observation::Column::ResourceId.eq(resource_id))
            .one(db)
            .await?
            .ok_or(OperationsError::Conflict(
                "the Plan-generation Observation is missing",
            ))?;
    if !source_observation.success
        || !current_observation.success
        || source_observation.authorization_id != binding.authorization_id
        || current_observation.authorization_id != binding.authorization_id
        || source_observation.adapter_id != "linux-native"
        || current_observation.adapter_id != "linux-native"
    {
        return Err(OperationsError::Conflict(
            "source or Plan-generation Observation is no longer valid",
        ));
    }
    let source_snapshot = device_snapshot::Entity::find()
        .filter(device_snapshot::Column::TenantId.eq(details.plan.tenant_id))
        .filter(device_snapshot::Column::ResourceId.eq(resource_id))
        .filter(device_snapshot::Column::ObservationId.eq(binding.source_observation_id))
        .filter(device_snapshot::Column::Id.eq(binding.source_snapshot_id))
        .one(db)
        .await?
        .ok_or(OperationsError::Conflict("the source Snapshot is missing"))?;
    let current_snapshot = device_snapshot::Entity::find()
        .filter(device_snapshot::Column::TenantId.eq(details.plan.tenant_id))
        .filter(device_snapshot::Column::ResourceId.eq(resource_id))
        .filter(device_snapshot::Column::ObservationId.eq(binding.current_observation_id))
        .filter(device_snapshot::Column::Id.eq(binding.current_snapshot_id))
        .one(db)
        .await?
        .ok_or(OperationsError::Conflict(
            "the Plan-generation Snapshot is missing",
        ))?;
    if source_snapshot.normalized_data != source_observation.normalized_data
        || current_snapshot.normalized_data != current_observation.normalized_data
        || source_observation
            .normalized_data
            .pointer(&binding.source_observation_json_pointer)
            != Some(&binding.source_observed_value)
        || current_observation
            .normalized_data
            .pointer(&binding.current_observation_json_pointer)
            != Some(&binding.source_observed_value)
    {
        return Err(OperationsError::Conflict(
            "Observation or Snapshot contents no longer match the immutable interface mutation evidence",
        ));
    }

    let latest_observation = device_observation::Entity::find()
        .filter(device_observation::Column::TenantId.eq(details.plan.tenant_id))
        .filter(device_observation::Column::ResourceId.eq(resource_id))
        .order_by_desc(device_observation::Column::ObservedAt)
        .order_by_desc(device_observation::Column::ReceivedAt)
        .order_by_desc(device_observation::Column::Id)
        .one(db)
        .await?;
    if latest_observation.as_ref().map(|item| item.id) != Some(binding.current_observation_id) {
        return Err(OperationsError::Conflict(
            "a newer Observation superseded the Plan-generation evidence",
        ));
    }

    let interface_query = if lock_rows {
        "SELECT id, resource_id, name FROM interfaces \
         WHERE tenant_id=$1 AND resource_id=$2 AND id=$3 FOR SHARE"
    } else {
        "SELECT id, resource_id, name FROM interfaces \
         WHERE tenant_id=$1 AND resource_id=$2 AND id=$3"
    };
    let interface: Option<InventoryMtuInterface> = fetch_one(
        db,
        interface_query,
        vec![
            details.plan.tenant_id.into(),
            resource_id.into(),
            binding.interface_id.into(),
        ],
    )
    .await?;
    let interface = interface.ok_or(OperationsError::Conflict(
        "the bound Inventory Interface no longer exists",
    ))?;
    if interface.id != binding.interface_id
        || interface.resource_id != resource_id
        || interface.name != binding.interface_name
    {
        return Err(OperationsError::Conflict(
            "Inventory Interface identity or name changed after Plan creation",
        ));
    }
    if let Some(cidr) = address_cidr.as_deref() {
        let observed_state = crate::interface_address::AddressObservedState::from_value(
            &binding.source_observed_value,
        )
        .ok_or(OperationsError::Conflict(
            "address Drift has an unsupported observed state",
        ))?;
        let (source_state, _) = crate::interface_address::resolve_interface_address_state(
            &source_observation.normalized_data,
            &binding.interface_name,
            cidr,
        )
        .map_err(|_| {
            OperationsError::Conflict("source Observation address evidence is inconsistent")
        })?;
        let (current_state, _) = crate::interface_address::resolve_interface_address_state(
            &current_observation.normalized_data,
            &binding.interface_name,
            cidr,
        )
        .map_err(|_| {
            OperationsError::Conflict("current Observation address evidence is inconsistent")
        })?;
        if source_state != observed_state || current_state != observed_state {
            return Err(OperationsError::Conflict(
                "the captured address state no longer matches the authorized Interface Observation",
            ));
        }
        let assignment = crate::interface_address::resolve_managed_ipam_assignment(
            db,
            details.plan.tenant_id,
            resource_id,
            binding.interface_id,
            cidr,
        )
        .await
        .map_err(|_| {
            OperationsError::Conflict(
                "address is not backed by one managed, VRF/L2-consistent IPAM Assignment",
            )
        })?;
        if action == Some("add_address")
            && desired_state.get("scope").and_then(JsonValue::as_str)
                != Some(assignment.linux_scope.as_str())
        {
            return Err(OperationsError::Conflict(
                "Address scope differs from the managed IPAM address scope",
            ));
        }
        if action == Some("remove_address") {
            for observation in [
                &source_observation.normalized_data,
                &current_observation.normalized_data,
            ] {
                let interface_records =
                    crate::interface_address::observed_interface_address_records(
                        observation,
                        &binding.interface_name,
                    );
                let target_records = interface_records
                    .iter()
                    .copied()
                    .filter(|record| crate::adapters::address_record_matches(record, cidr))
                    .collect::<Vec<_>>();
                if target_records.len() == 1
                    && crate::device_agent::ipv4_primary_removal_would_drop_secondaries(
                        target_records[0],
                        &interface_records,
                    )
                {
                    return Err(OperationsError::Conflict(
                        "removing this IPv4 primary would also remove secondary addresses in the same subnet",
                    ));
                }
            }
            let target_ip = cidr
                .split_once('/')
                .and_then(|(host, _)| host.parse::<std::net::IpAddr>().ok());
            let management_ip = ["management_address", "management_ip", "ssh_host"]
                .iter()
                .filter_map(|field| authorization.target.get(*field).and_then(JsonValue::as_str))
                .filter_map(|value| value.parse::<std::net::IpAddr>().ok())
                .find(|value| Some(*value) == target_ip);
            if management_ip.is_some() {
                return Err(OperationsError::Conflict(
                    "the address is configured as a management endpoint and cannot be removed",
                ));
            }
        }
    }
    Ok(())
}

/// Bind Bridge VLAN mutations to the same-Tenant, same-Resource network
/// inventory before Preview and again at the external Apply boundary. The
/// Adapter / Device Agent still re-check live Linux state; this check proves
/// that the typed intent names the modeled Bridge, member Port, and scoped
/// VLAN rather than an arbitrary interface tuple.
async fn validate_bridge_vlan_inventory_binding(
    db: &impl ConnectionTrait,
    details: &PlanDetails,
    authorization_targets: &BTreeMap<Uuid, JsonValue>,
    lock_rows: bool,
) -> Result<(), OperationsError> {
    let target = &details.plan.desired_state;
    let action = target.get("action").and_then(JsonValue::as_str);
    if !matches!(
        action,
        Some("set_bridge_vlan_filtering" | "set_bridge_vlan_membership")
    ) {
        return Ok(());
    }
    if details.resource_ids.len() != 1 {
        return Err(OperationsError::Conflict(
            "Bridge VLAN mutation requires exactly one Resource",
        ));
    }
    let resource_id = details.resource_ids[0];
    let interface_name = target
        .get("interface")
        .and_then(JsonValue::as_str)
        .filter(|value| valid_interface_name(value))
        .ok_or(OperationsError::Conflict(
            "Bridge VLAN mutation requires a valid interface",
        ))?;
    let authorized_target = authorization_targets
        .get(&resource_id)
        .and_then(JsonValue::as_object)
        .ok_or(OperationsError::Conflict(
            "Bridge VLAN mutation has no Resource-scoped Discovery Authorization target",
        ))?;
    if authorized_target
        .get("interface")
        .and_then(JsonValue::as_str)
        != Some(interface_name)
    {
        return Err(OperationsError::Conflict(
            "Bridge VLAN interface must match the Resource-scoped Discovery Authorization interface",
        ));
    }

    let interface_sql = if lock_rows {
        "SELECT id,resource_id,name,interface_type,vlan_filtering FROM interfaces \
         WHERE tenant_id=$1 AND resource_id=$2 AND name=$3 FOR SHARE"
    } else {
        "SELECT id,resource_id,name,interface_type,vlan_filtering FROM interfaces \
         WHERE tenant_id=$1 AND resource_id=$2 AND name=$3"
    };
    let selected_interface: InventoryBridgeVlanInterface = fetch_one(
        db,
        interface_sql,
        vec![
            details.plan.tenant_id.into(),
            resource_id.into(),
            interface_name.into(),
        ],
    )
    .await?
    .ok_or(OperationsError::Conflict(
        "Bridge VLAN mutation interface is missing from this Resource's Inventory",
    ))?;
    if selected_interface.resource_id != resource_id || selected_interface.name != interface_name {
        return Err(OperationsError::Conflict(
            "Bridge VLAN mutation interface does not match the selected Resource",
        ));
    }
    if action == Some("set_bridge_vlan_filtering") {
        if selected_interface.interface_type != "bridge" {
            return Err(OperationsError::Conflict(
                "Bridge VLAN filtering mutation requires an Inventory Bridge interface",
            ));
        }
        return Ok(());
    }

    let port_name = interface_name;
    let bridge_name = target
        .get("bridge_interface")
        .and_then(JsonValue::as_str)
        .filter(|value| valid_interface_name(value) && *value != port_name)
        .ok_or(OperationsError::Conflict(
            "Bridge VLAN membership mutation requires a different valid Bridge interface",
        ))?;
    let vlan_id = target
        .get("vlan_id")
        .and_then(JsonValue::as_u64)
        .filter(|value| (1..=4094).contains(value))
        .ok_or(OperationsError::Conflict(
            "Bridge VLAN membership mutation requires a valid VLAN ID",
        ))?;
    let present =
        target
            .get("present")
            .and_then(JsonValue::as_bool)
            .ok_or(OperationsError::Conflict(
                "Bridge VLAN membership mutation requires a boolean present value",
            ))?;
    let tagged =
        target
            .get("tagged")
            .and_then(JsonValue::as_bool)
            .ok_or(OperationsError::Conflict(
                "Bridge VLAN membership mutation requires a boolean tagged value",
            ))?;
    let pvid = target
        .get("pvid")
        .and_then(JsonValue::as_bool)
        .ok_or(OperationsError::Conflict(
            "Bridge VLAN membership mutation requires a boolean pvid value",
        ))?;
    if (pvid && tagged) || (!tagged && !present) {
        return Err(OperationsError::Conflict(
            "Bridge VLAN PVID must be untagged and absent membership flags must use the canonical form",
        ));
    }

    let bridge: InventoryBridgeVlanInterface = fetch_one(
        db,
        interface_sql,
        vec![
            details.plan.tenant_id.into(),
            resource_id.into(),
            bridge_name.into(),
        ],
    )
    .await?
    .ok_or(OperationsError::Conflict(
        "Bridge VLAN mutation Bridge is missing from this Resource's Inventory",
    ))?;
    if bridge.resource_id != resource_id
        || bridge.name != bridge_name
        || bridge.interface_type != "bridge"
        || !bridge.vlan_filtering
    {
        return Err(OperationsError::Conflict(
            "Bridge VLAN membership mutation requires an Inventory Bridge with VLAN filtering enabled",
        ));
    }

    if selected_interface.id == bridge.id
        || matches!(
            selected_interface.interface_type.as_str(),
            "bridge" | "tunnel"
        )
    {
        return Err(OperationsError::Conflict(
            "Bridge VLAN mutation Port does not match the selected Resource and Bridge",
        ));
    }

    let relation_sql = if lock_rows {
        "SELECT id FROM interface_relations WHERE tenant_id=$1 \
         AND source_interface_id=$2 AND target_interface_id=$3 AND kind='bridge_member' FOR SHARE"
    } else {
        "SELECT id FROM interface_relations WHERE tenant_id=$1 \
         AND source_interface_id=$2 AND target_interface_id=$3 AND kind='bridge_member'"
    };
    let relation: InventoryBridgeMemberRelation = fetch_one(
        db,
        relation_sql,
        vec![
            details.plan.tenant_id.into(),
            bridge.id.into(),
            selected_interface.id.into(),
        ],
    )
    .await?
    .ok_or(OperationsError::Conflict(
        "Bridge VLAN mutation Bridge-member relation is missing",
    ))?;
    if relation.id.is_nil() {
        return Err(OperationsError::Conflict(
            "Bridge VLAN Inventory returned an invalid member relation identity",
        ));
    }

    let vlan_sql = if lock_rows {
        "SELECT id FROM vlans WHERE tenant_id=$1 AND resource_id=$2 \
         AND scope_interface_id=$3 AND vlan_id=$4 FOR SHARE"
    } else {
        "SELECT id FROM vlans WHERE tenant_id=$1 AND resource_id=$2 \
         AND scope_interface_id=$3 AND vlan_id=$4"
    };
    let vlan: InventoryBridgeVlanRecord = fetch_one(
        db,
        vlan_sql,
        vec![
            details.plan.tenant_id.into(),
            resource_id.into(),
            bridge.id.into(),
            (vlan_id as i32).into(),
        ],
    )
    .await?
    .ok_or(OperationsError::Conflict(
        "Bridge VLAN mutation VLAN is missing or is not scoped to the selected Bridge",
    ))?;
    if vlan.id.is_nil() {
        return Err(OperationsError::Conflict(
            "Bridge VLAN Inventory returned an invalid VLAN identity",
        ));
    }
    Ok(())
}

/// Bind static route changes to a same-Tenant, same-Resource Interface, its
/// selected VRF / routing table, and managed IPAM Prefix records. The
/// destination Prefix identifies the routed Network. A non-link-local
/// gateway must be inside a managed connected Prefix attached to the output
/// Interface's L2Domain. IPv6 link-local gateways are scoped to that exact
/// output Interface.
async fn validate_static_route_inventory_binding(
    db: &impl ConnectionTrait,
    details: &PlanDetails,
    authorization_targets: &BTreeMap<Uuid, JsonValue>,
    lock_rows: bool,
) -> Result<(), OperationsError> {
    let action = details
        .plan
        .desired_state
        .get("action")
        .and_then(JsonValue::as_str);
    if !matches!(action, Some("add_static_route" | "remove_static_route")) {
        return Ok(());
    }
    let plan = StaticRoutePlan::parse(&details.plan.desired_state).map_err(|_| {
        OperationsError::Conflict("Static Route Plan does not match the typed schema")
    })?;
    let command = plan.command().map_err(|_| {
        OperationsError::Conflict("Static Route Plan contains invalid route fields")
    })?;
    if details.resource_ids.len() != 1
        || details.plan.adapter_id != "linux-native"
        || details.plan.operation != "configure-interface"
    {
        return Err(OperationsError::Conflict(
            "Static Route mutation requires one Linux Native Resource and one configure-interface Plan",
        ));
    }
    let resource_id = details.resource_ids[0];
    let authorized_interface = authorization_targets
        .get(&resource_id)
        .and_then(JsonValue::as_object)
        .and_then(|target| target.get("interface"))
        .and_then(JsonValue::as_str)
        .ok_or(OperationsError::Conflict(
            "Static Route mutation requires a Resource-scoped Interface Discovery Authorization",
        ))?;
    if authorized_interface != plan.interface {
        return Err(OperationsError::Conflict(
            "Static Route output Interface differs from its Discovery Authorization target",
        ));
    }

    let interface_sql = if lock_rows {
        "SELECT id,resource_id,name,vrf_id FROM interfaces \
         WHERE tenant_id=$1 AND resource_id=$2 AND name=$3 FOR SHARE"
    } else {
        "SELECT id,resource_id,name,vrf_id FROM interfaces \
         WHERE tenant_id=$1 AND resource_id=$2 AND name=$3"
    };
    let interface: InventoryStaticRouteInterface = fetch_one(
        db,
        interface_sql,
        vec![
            details.plan.tenant_id.into(),
            resource_id.into(),
            plan.interface.clone().into(),
        ],
    )
    .await?
    .ok_or(OperationsError::Conflict(
        "Static Route output Interface is missing from this Resource's Inventory",
    ))?;
    if interface.id.is_nil()
        || interface.resource_id != resource_id
        || interface.name != plan.interface
        || interface.vrf_id != plan.vrf_id
    {
        return Err(OperationsError::Conflict(
            "Static Route Interface, Resource, and VRF binding does not match Inventory",
        ));
    }

    let (expected_table, expected_ipam_vrf_id) = if let Some(vrf_id) = interface.vrf_id {
        let vrf_sql = if lock_rows {
            "SELECT table_id,vrf_domain_id FROM vrfs WHERE tenant_id=$1 AND resource_id=$2 AND id=$3 FOR SHARE"
        } else {
            "SELECT table_id,vrf_domain_id FROM vrfs WHERE tenant_id=$1 AND resource_id=$2 AND id=$3"
        };
        let vrf: InventoryStaticRouteVrf = fetch_one(
            db,
            vrf_sql,
            vec![
                details.plan.tenant_id.into(),
                resource_id.into(),
                vrf_id.into(),
            ],
        )
        .await?
        .ok_or(OperationsError::Conflict(
            "Static Route Interface VRF is missing from this Resource's Inventory",
        ))?;
        let table_id = vrf.table_id.filter(|table| {
            *table > 0 && *table <= i64::from(u32::MAX) && !matches!(*table, 253..=255)
        });
        let table_id = table_id.ok_or(OperationsError::Conflict(
            "Static Route VRF must have an explicit, non-reserved Linux routing table ID",
        ))? as u32;
        (table_id, Some(vrf.vrf_domain_id))
    } else {
        (254, None)
    };
    if command.table != expected_table {
        return Err(OperationsError::Conflict(
            "Static Route table must match the output Interface's VRF table, or main table 254 for the default VRF",
        ));
    }

    let prefix_sql = if lock_rows {
        "SELECT prefix::text AS prefix,l2_domain_id,vrf_id,management_state FROM ip_prefixes \
         WHERE tenant_id=$1 AND id=$2 FOR SHARE"
    } else {
        "SELECT prefix::text AS prefix,l2_domain_id,vrf_id,management_state FROM ip_prefixes \
         WHERE tenant_id=$1 AND id=$2"
    };
    let destination: InventoryStaticRoutePrefix = fetch_one(
        db,
        prefix_sql,
        vec![
            details.plan.tenant_id.into(),
            plan.destination_prefix_id.into(),
        ],
    )
    .await?
    .ok_or(OperationsError::Conflict(
        "Static Route destination Network Prefix is missing from this Tenant's IPAM",
    ))?;
    if destination.prefix != command.destination
        || destination.l2_domain_id.is_none()
        || destination.vrf_id != expected_ipam_vrf_id
        || destination.management_state != "managed"
    {
        return Err(OperationsError::Conflict(
            "Static Route destination must exactly match a managed IPAM Prefix in the output Interface's VRF",
        ));
    }

    let gateway_is_link_local_v6 = command.family == 6
        && command
            .gateway
            .parse::<std::net::Ipv6Addr>()
            .is_ok_and(|address| address.segments()[0] & 0xffc0 == 0xfe80);
    if gateway_is_link_local_v6 {
        if plan.gateway_prefix_id.is_some()
            || plan.gateway_scope_interface.as_deref() != Some(plan.interface.as_str())
        {
            return Err(OperationsError::Conflict(
                "IPv6 link-local Static Route gateways require the output Interface as scope and no global gateway Prefix",
            ));
        }
    } else {
        if plan.gateway_scope_interface.is_some() {
            return Err(OperationsError::Conflict(
                "gateway_scope_interface is only valid for an IPv6 link-local gateway",
            ));
        }
        let gateway_prefix_id = plan.gateway_prefix_id.ok_or(OperationsError::Conflict(
            "Static Route gateway must be backed by a managed connected IPAM Prefix",
        ))?;
        let gateway_sql = if lock_rows {
            "SELECT prefix::text AS prefix,l2_domain_id,vrf_id,management_state, \
                    ($3::inet <<= prefix) AS contains_gateway \
             FROM ip_prefixes WHERE tenant_id=$1 AND id=$2 FOR SHARE"
        } else {
            "SELECT prefix::text AS prefix,l2_domain_id,vrf_id,management_state, \
                    ($3::inet <<= prefix) AS contains_gateway \
             FROM ip_prefixes WHERE tenant_id=$1 AND id=$2"
        };
        let gateway_prefix: InventoryStaticRouteGatewayPrefix = fetch_one(
            db,
            gateway_sql,
            vec![
                details.plan.tenant_id.into(),
                gateway_prefix_id.into(),
                command.gateway.clone().into(),
            ],
        )
        .await?
        .ok_or(OperationsError::Conflict(
            "Static Route gateway Network Prefix is missing from this Tenant's IPAM",
        ))?;
        let l2_domain_id = gateway_prefix
            .l2_domain_id
            .ok_or(OperationsError::Conflict(
                "Static Route gateway Prefix must identify a connected L2Domain",
            ))?;
        if gateway_prefix.prefix.is_empty()
            || !gateway_prefix.contains_gateway
            || gateway_prefix.vrf_id != expected_ipam_vrf_id
            || gateway_prefix.management_state != "managed"
        {
            return Err(OperationsError::Conflict(
                "Static Route gateway must belong to a managed connected Prefix in the output Interface's VRF",
            ));
        }
        let membership_sql = if lock_rows {
            "SELECT true AS member FROM interface_l2_domain_memberships \
             WHERE tenant_id=$1 AND interface_id=$2 AND l2_domain_id=$3 FOR SHARE"
        } else {
            "SELECT true AS member FROM interface_l2_domain_memberships \
             WHERE tenant_id=$1 AND interface_id=$2 AND l2_domain_id=$3"
        };
        let membership: InventoryStaticRouteMembership = fetch_one(
            db,
            membership_sql,
            vec![
                details.plan.tenant_id.into(),
                interface.id.into(),
                l2_domain_id.into(),
            ],
        )
        .await?
        .ok_or(OperationsError::Conflict(
            "Static Route gateway L2Domain must be attached to the output Interface",
        ))?;
        if !membership.member {
            return Err(OperationsError::Conflict(
                "Static Route gateway L2Domain must be attached to the output Interface",
            ));
        }
        let assignment_sql = if lock_rows {
            "SELECT true AS assigned FROM ip_assignments assignment \
             JOIN ip_addresses address ON address.tenant_id=assignment.tenant_id \
                                      AND address.id=assignment.ip_address_id \
             WHERE assignment.tenant_id=$1 AND assignment.interface_id=$2 \
               AND assignment.l2_domain_id=$3 AND assignment.prefix_id=$4 \
               AND assignment.vrf_id IS NOT DISTINCT FROM $5::uuid \
               AND assignment.management_state='managed' \
               AND address.management_state='managed' AND address.address_type='unicast' \
             FOR SHARE OF assignment,address"
        } else {
            "SELECT true AS assigned FROM ip_assignments assignment \
             JOIN ip_addresses address ON address.tenant_id=assignment.tenant_id \
                                      AND address.id=assignment.ip_address_id \
             WHERE assignment.tenant_id=$1 AND assignment.interface_id=$2 \
               AND assignment.l2_domain_id=$3 AND assignment.prefix_id=$4 \
               AND assignment.vrf_id IS NOT DISTINCT FROM $5::uuid \
               AND assignment.management_state='managed' \
               AND address.management_state='managed' AND address.address_type='unicast'"
        };
        let assignment: InventoryStaticRouteAssignment = fetch_one(
            db,
            assignment_sql,
            vec![
                details.plan.tenant_id.into(),
                interface.id.into(),
                l2_domain_id.into(),
                gateway_prefix_id.into(),
                expected_ipam_vrf_id.into(),
            ],
        )
        .await?
        .ok_or(OperationsError::Conflict(
            "Static Route gateway requires a managed unicast IP assignment from its Prefix on the output Interface",
        ))?;
        if !assignment.assigned {
            return Err(OperationsError::Conflict(
                "Static Route gateway Prefix is not assigned to the output Interface",
            ));
        }
    }
    Ok(())
}

fn valid_interface_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 15
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b':'))
}

async fn authorize_human_principal(
    tx: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
    action: &str,
    resource_ids: &[Uuid],
) -> Result<(), OperationsError> {
    auth::lock_policy_subject_for_execution(tx, tenant_id, principal_id).await?;
    let authority: Option<PrincipalAuthority> = fetch_one(
        tx,
        "SELECT principal.kind, principal.is_system_admin, \
                (local_user.principal_id IS NULL OR local_user.disabled_at IS NOT NULL) AS disabled \
         FROM principals principal LEFT JOIN local_users local_user \
           ON local_user.principal_id=principal.id \
         WHERE principal.tenant_id=$1 AND principal.id=$2",
        vec![tenant_id.into(), principal_id.into()],
    )
    .await?;
    let authority = authority.ok_or(OperationsError::PermissionDenied)?;
    if authority.kind != "user" || authority.disabled {
        return Err(OperationsError::PermissionDenied);
    }
    for resource_id in resource_ids {
        if !auth::authorize_principal(
            tx,
            tenant_id,
            principal_id,
            &authority.kind,
            authority.is_system_admin,
            action,
            Some(*resource_id),
        )
        .await?
        {
            return Err(OperationsError::PermissionDenied);
        }
    }
    Ok(())
}

async fn invalidate_plan_approvals_in(
    tx: &impl ConnectionTrait,
    tenant_id: Uuid,
    plan_id: Uuid,
    invalidation: ApprovalInvalidation<'_>,
) -> Result<u64, OperationsError> {
    let ApprovalInvalidation {
        actor_principal_id,
        resource_id,
        reason,
        replacement_preview_id,
        replacement_preview_revision,
    } = invalidation;
    let invalidated = execute(
        tx,
        "UPDATE operation_approvals SET invalidated_at=clock_timestamp(), invalidation_reason=$3 \
         WHERE tenant_id=$1 AND plan_id=$2 AND decision='approved' AND invalidated_at IS NULL",
        vec![tenant_id.into(), plan_id.into(), reason.into()],
    )
    .await?
    .rows_affected();
    if invalidated == 0 {
        return Ok(0);
    }
    let payload = json!({
        "plan_id": plan_id,
        "invalidated_approvals": invalidated,
        "reason": reason,
        "replacement_preview_id": replacement_preview_id,
        "replacement_preview_revision": replacement_preview_revision,
    });
    auth::append_audit(
        tx,
        tenant_id,
        actor_principal_id,
        resource_id,
        "operations.plan_approvals_invalidated",
        payload.clone(),
    )
    .await?;
    crate::jobs::append_outbox_event(
        tx,
        tenant_id,
        &format!(
            "operation-plan:{plan_id}:approvals-invalidated:{}:{replacement_preview_revision}:{reason}",
            replacement_preview_id.map_or_else(|| "none".to_owned(), |id| id.to_string())
        ),
        "operations.plan_approvals_invalidated",
        "operation_plan",
        plan_id,
        payload,
    )
    .await
    .map_err(|_| OperationsError::Conflict("could not persist Approval invalidation Outbox event"))?;
    Ok(invalidated)
}

struct ApprovalInvalidation<'a> {
    actor_principal_id: Option<Uuid>,
    resource_id: Option<Uuid>,
    reason: &'a str,
    replacement_preview_id: Option<Uuid>,
    replacement_preview_revision: i64,
}

async fn invalidate_reconciliation_approvals_after_abort(
    db: &DatabaseConnection,
    active: &ActiveRun,
    actor_principal_id: Option<Uuid>,
    reason: &str,
) -> Result<(), OperationsError> {
    if active.plan.reconciliation_id.is_none() {
        return Ok(());
    }
    let tx = db.begin().await?;
    let current: Option<OperationPlan> = fetch_one(
        &tx,
        "SELECT * FROM operation_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![active.plan.tenant_id.into(), active.plan.id.into()],
    )
    .await?;
    let current = current.ok_or(OperationsError::NotFound)?;
    lock_resources(&tx, active.plan.tenant_id, &active.resource_ids).await?;
    invalidate_plan_approvals_in(
        &tx,
        active.plan.tenant_id,
        active.plan.id,
        ApprovalInvalidation {
            actor_principal_id,
            resource_id: active.resource_ids.first().copied(),
            reason,
            replacement_preview_id: current.preview_id,
            replacement_preview_revision: current.preview_revision,
        },
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn validate_reconciliation_apply_approval(
    tx: &impl ConnectionTrait,
    details: &PlanDetails,
    lock_policy_subjects: bool,
) -> Result<(), OperationsError> {
    let mut last_state_error = None;
    for approval in details
        .approvals
        .iter()
        .filter(|approval| approval.decision == "approved")
    {
        match validate_reconciliation_approval_authority(
            tx,
            details,
            approval,
            lock_policy_subjects,
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(error) if is_approval_state_failure(&error) => {
                last_state_error = Some(error);
            }
            Err(error) => return Err(error),
        }
    }
    if let Some(error) = last_state_error {
        return Err(error);
    }
    Err(OperationsError::Conflict(
        "Reconciliation Plan requires an unexpired Approval for the current Preview identity and digest",
    ))
}

async fn validate_reconciliation_approval_authority(
    tx: &impl ConnectionTrait,
    details: &PlanDetails,
    approval: &PlanApproval,
    lock_policy_subjects: bool,
) -> Result<(), OperationsError> {
    let requester_id = details.plan.requested_by_principal_id;
    if approval.decision != "approved" || approval.approver_principal_id == requester_id {
        return Err(OperationsError::Conflict(
            "Reconciliation Plan requires Approval from a different Principal",
        ));
    }
    let approval_current: Option<Exists> = fetch_one(
        tx,
        "SELECT EXISTS(SELECT 1 FROM operation_approvals approval \
          JOIN operation_plans plan ON plan.tenant_id=approval.tenant_id AND plan.id=approval.plan_id \
          WHERE approval.tenant_id=$1 AND approval.plan_id=$2 AND approval.id=$3 \
            AND approval.decision='approved' AND approval.invalidated_at IS NULL \
            AND approval.preview_id=$4 AND approval.preview_revision=$5 \
            AND approval.plan_digest=$6 AND approval.expires_at>clock_timestamp() \
            AND plan.expires_at>clock_timestamp() AND approval.expires_at<=plan.expires_at \
            AND plan.preview_id=approval.preview_id AND plan.preview_revision=approval.preview_revision \
            AND plan.plan_digest=approval.plan_digest \
        ) AS exists",
        vec![
            details.plan.tenant_id.into(),
            details.plan.id.into(),
            approval.id.into(),
            approval.preview_id.into(),
            approval.preview_revision.into(),
            approval.plan_digest.clone().into(),
        ],
    )
    .await?;
    if !approval_current.is_some_and(|row| row.exists) {
        return Err(OperationsError::Conflict(
            "the Approval expired or was invalidated before the execution boundary",
        ));
    }

    if lock_policy_subjects {
        let mut principal_ids = vec![requester_id, approval.approver_principal_id];
        principal_ids.sort_unstable();
        principal_ids.dedup();
        for principal_id in &principal_ids {
            auth::lock_policy_subject_for_execution(tx, details.plan.tenant_id, *principal_id)
                .await?;
        }
    }
    authorize_human_principal_without_relocking(
        tx,
        details.plan.tenant_id,
        requester_id,
        &[
            "operations:plan",
            "discovery:read",
            "devices:plan",
            "operations:apply",
            "devices:apply",
            "devices:config",
        ],
        &details.resource_ids,
    )
    .await?;
    authorize_human_principal_without_relocking(
        tx,
        details.plan.tenant_id,
        approval.approver_principal_id,
        &["operations:approve"],
        &details.resource_ids,
    )
    .await?;
    Ok(())
}

async fn authorize_human_principal_without_relocking(
    tx: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
    actions: &[&str],
    resource_ids: &[Uuid],
) -> Result<(), OperationsError> {
    let authority: Option<PrincipalAuthority> = fetch_one(
        tx,
        "SELECT principal.kind, principal.is_system_admin, \
                (local_user.principal_id IS NULL OR local_user.disabled_at IS NOT NULL) AS disabled \
         FROM principals principal LEFT JOIN local_users local_user \
           ON local_user.principal_id=principal.id \
         WHERE principal.tenant_id=$1 AND principal.id=$2",
        vec![tenant_id.into(), principal_id.into()],
    )
    .await?;
    let authority = authority.ok_or(OperationsError::PermissionDenied)?;
    if authority.kind != "user" || authority.disabled {
        return Err(OperationsError::PermissionDenied);
    }
    for action in actions {
        for resource_id in resource_ids {
            if !auth::authorize_principal(
                tx,
                tenant_id,
                principal_id,
                &authority.kind,
                authority.is_system_admin,
                action,
                Some(*resource_id),
            )
            .await?
            {
                return Err(OperationsError::PermissionDenied);
            }
        }
    }
    Ok(())
}

/// Capture the immutable Resource / Adapter / target binding that a Plan is
/// previewed against. The fingerprint is included in the Plan digest; the
/// target itself is passed to every later bridge call and compared with the
/// currently persisted authorization immediately before adapter execution.
async fn authorization_target_snapshot(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    adapter_id: &str,
    require_config_change: bool,
    resource_ids: &[Uuid],
    authorization_ids: &BTreeMap<Uuid, Uuid>,
) -> Result<AuthorizationTargetSnapshot, OperationsError> {
    authorization_target_snapshot_inner(
        db,
        tenant_id,
        adapter_id,
        require_config_change,
        resource_ids,
        authorization_ids,
        true,
    )
    .await
}

async fn authorization_target_snapshot_inner(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    adapter_id: &str,
    require_config_change: bool,
    resource_ids: &[Uuid],
    authorization_ids: &BTreeMap<Uuid, Uuid>,
    lock_rows: bool,
) -> Result<AuthorizationTargetSnapshot, OperationsError> {
    let mut targets = BTreeMap::new();
    let mut fingerprints = BTreeMap::new();
    for (resource_id, authorization_id) in authorization_ids {
        if !resource_ids.contains(resource_id) {
            return Err(OperationsError::Conflict(
                "a Discovery authorization references a Resource outside this Plan",
            ));
        }
        // Keep the selected Authorization stable through the caller's
        // transaction. Preview commit and the execution boundary call this
        // after locking Resources, so a concurrent retarget / revoke cannot
        // slip between the final check and the Plan or Run commit. The
        // BTreeMap iteration above gives multi-Resource callers one lock order.
        let authorization_query = if lock_rows {
            "SELECT resource_id, adapter_id, target, enabled, read_allowed, config_change_allowed FROM discovery_authorizations \
             WHERE tenant_id = $1 AND id = $2 AND resource_id = $3 FOR SHARE"
        } else {
            "SELECT resource_id, adapter_id, target, enabled, read_allowed, config_change_allowed FROM discovery_authorizations \
             WHERE tenant_id = $1 AND id = $2 AND resource_id = $3"
        };
        let row: Option<AuthorizationTargetRow> = fetch_one(
            db,
            authorization_query,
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
        if !row.enabled
            || !row.read_allowed
            || (require_config_change && !row.config_change_allowed)
        {
            return Err(OperationsError::Conflict(
                "a selected Discovery authorization no longer permits reading and configuration changes for Operations",
            ));
        }
        let fingerprint = json_digest(&json!({
            "authorization_id": authorization_id,
            "tenant_id": tenant_id,
            "resource_id": resource_id,
            "adapter_id": adapter_id,
            "enabled": row.enabled,
            "read_allowed": row.read_allowed,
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
        mark_external_start(db, &active, Some(&mut execution_request)).await?;
        let report = registry
            .apply(&execution_request)
            .await
            .map_err(OperationsError::Adapter)?;
        #[cfg(feature = "test-core-harness")]
        if active.plan.adapter_id == crate::test_support::core_crash_adapter::ADAPTER_ID {
            crate::test_support::core_crash_adapter::wait_after_apply_completion(
                active.plan.id,
                active.id,
                &active.resource_ids,
                &report,
            )
            .await
            .map_err(OperationsError::Adapter)?;
        }
        let (status, step_count) =
            persist_step_results(db, &active, "apply", &report.steps).await?;
        if step_count == 0 {
            return Err(OperationsError::Conflict(
                "the Adapter Registry returned no execution step results",
            ));
        }
        if status != "succeeded" {
            return Err(OperationsError::Adapter(AdapterError::Failed(
                format!("Apply completed with {status} Resource outcomes; every target remains fenced for reconciliation"),
            )));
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
        mark_external_start(db, &active, None).await?;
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
        mark_external_start(db, &active, Some(&mut rollback_request)).await?;
        let report = registry.rollback(&rollback_request).await.map_err(OperationsError::Adapter)?;
        let (step_status, step_count) = persist_step_results(db, &active, "rollback", &report.steps).await?;
        if step_count == 0 {
            return Err(OperationsError::Conflict("the Adapter Registry returned no rollback step results"));
        }
        let status = step_status.as_str();
        if status != "succeeded" {
            return Err(OperationsError::Adapter(AdapterError::Failed(
                format!("Rollback returned {status} Resource outcomes; every target remains fenced for reconciliation"),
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
    let calculated_digest = plan_digest(
        &details.plan,
        &details.resource_ids,
        &details.plan.adapter_preview,
        &details.plan.capabilities,
        &details.plan.preconditions,
    )?;
    if calculated_digest != stored_digest {
        if details.plan.reconciliation_id.is_some() {
            invalidate_plan_approvals_in(
                &tx,
                tenant_id,
                plan_id,
                ApprovalInvalidation {
                    actor_principal_id: Some(principal_id),
                    resource_id: details.resource_ids.first().copied(),
                    reason: "plan_content_changed",
                    replacement_preview_id: details.plan.preview_id,
                    replacement_preview_revision: details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
        }
        return Err(OperationsError::Conflict(
            "saved Plan content no longer matches its immutable digest",
        ));
    }
    if stored_digest != digest {
        return Err(OperationsError::Conflict(
            "the supplied plan digest is stale",
        ));
    }
    let preview_active: Option<Exists> = fetch_one(
        &tx,
        "SELECT (expires_at IS NOT NULL AND expires_at>clock_timestamp()) AS exists \
         FROM operation_plans WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    if !preview_active.is_some_and(|row| row.exists) {
        if details.plan.reconciliation_id.is_some() {
            invalidate_plan_approvals_in(
                &tx,
                tenant_id,
                plan_id,
                ApprovalInvalidation {
                    actor_principal_id: Some(principal_id),
                    resource_id: details.resource_ids.first().copied(),
                    reason: "preview_expired",
                    replacement_preview_id: details.plan.preview_id,
                    replacement_preview_revision: details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
        }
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
            let mut invalidation_reason = "approval_not_current";
            let approved = if details.plan.reconciliation_id.is_some() {
                match validate_reconciliation_apply_approval(&tx, &details, false).await {
                    Ok(()) => true,
                    Err(OperationsError::PermissionDenied) => {
                        invalidation_reason = "principal_or_approval_authority_changed";
                        false
                    }
                    Err(error) if is_approval_state_failure(&error) => false,
                    Err(error) => return Err(error),
                }
            } else {
                details.approvals.iter().any(|approval| {
                    approval.currently_valid
                        && approval.decision == "approved"
                        && approval.plan_digest == digest
                        && approval.approver_principal_id != details.plan.requested_by_principal_id
                        && Some(approval.preview_id) == details.plan.preview_id
                        && approval.preview_revision == details.plan.preview_revision
                })
            };
            if !approved || details.plan.status != "approved" {
                if details.plan.reconciliation_id.is_some() {
                    invalidate_plan_approvals_in(
                        &tx,
                        tenant_id,
                        plan_id,
                        ApprovalInvalidation {
                            actor_principal_id: Some(principal_id),
                            resource_id: details.resource_ids.first().copied(),
                            reason: invalidation_reason,
                            replacement_preview_id: details.plan.preview_id,
                            replacement_preview_revision: details.plan.preview_revision,
                        },
                    )
                    .await?;
                    tx.commit().await?;
                }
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
    if let Err(error) =
        ensure_action_allowed(&tx, tenant_id, &details.resource_ids, protection_action).await
    {
        if phase == "apply" && details.plan.reconciliation_id.is_some() {
            invalidate_plan_approvals_in(
                &tx,
                tenant_id,
                plan_id,
                ApprovalInvalidation {
                    actor_principal_id: Some(principal_id),
                    resource_id: details.resource_ids.first().copied(),
                    reason: "resource_protection_changed",
                    replacement_preview_id: details.plan.preview_id,
                    replacement_preview_revision: details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
        }
        return Err(error);
    }
    let adapter_plan: AdapterPlan = serde_json::from_value(details.plan.adapter_preview.clone())
        .map_err(|_| OperationsError::Conflict("the saved adapter preview is invalid"))?;
    let authorization_ids: BTreeMap<Uuid, Uuid> =
        serde_json::from_value(details.plan.adapter_authorizations.clone()).map_err(|_| {
            OperationsError::Conflict("the saved Discovery authorization mapping is invalid")
        })?;
    let run_id = Uuid::new_v4();
    let lease_owner = Uuid::new_v4();
    let lease_generation = 1_i64;
    lock_resources(&tx, tenant_id, &details.resource_ids).await?;
    ensure_resource_unowned(&tx, tenant_id, &details.resource_ids).await?;
    if let Err(error) =
        ensure_action_allowed(&tx, tenant_id, &details.resource_ids, protection_action).await
    {
        if phase == "apply" && details.plan.reconciliation_id.is_some() {
            invalidate_plan_approvals_in(
                &tx,
                tenant_id,
                plan_id,
                ApprovalInvalidation {
                    actor_principal_id: Some(principal_id),
                    resource_id: details.resource_ids.first().copied(),
                    reason: "resource_protection_changed",
                    replacement_preview_id: details.plan.preview_id,
                    replacement_preview_revision: details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
        }
        return Err(error);
    }
    // Authorization rows are locked only after the sorted Resource rows,
    // matching Preview and the external-start transaction's lock order.
    let authorization_snapshot = match authorization_target_snapshot(
        &tx,
        tenant_id,
        &details.plan.adapter_id,
        phase != "verify",
        &details.resource_ids,
        &authorization_ids,
    )
    .await
    {
        Ok(snapshot) => snapshot,
        Err(error) => {
            if phase == "apply" && details.plan.reconciliation_id.is_some() {
                invalidate_plan_approvals_in(
                    &tx,
                    tenant_id,
                    plan_id,
                    ApprovalInvalidation {
                        actor_principal_id: Some(principal_id),
                        resource_id: details.resource_ids.first().copied(),
                        reason: "authorization_changed",
                        replacement_preview_id: details.plan.preview_id,
                        replacement_preview_revision: details.plan.preview_revision,
                    },
                )
                .await?;
                tx.commit().await?;
            }
            return Err(error);
        }
    };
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
        if phase == "apply" && details.plan.reconciliation_id.is_some() {
            invalidate_plan_approvals_in(
                &tx,
                tenant_id,
                plan_id,
                ApprovalInvalidation {
                    actor_principal_id: Some(principal_id),
                    resource_id: details.resource_ids.first().copied(),
                    reason: "authorization_changed",
                    replacement_preview_id: details.plan.preview_id,
                    replacement_preview_revision: details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
        }
        return Err(OperationsError::Conflict(
            "a Discovery authorization target changed after Preview; generate a new Preview before execution",
        ));
    }
    if phase == "apply" && details.plan.reconciliation_id.is_some() {
        if let Err(error) = validate_reconciliation_mtu_evidence(&tx, &details, true).await {
            invalidate_plan_approvals_in(
                &tx,
                tenant_id,
                plan_id,
                ApprovalInvalidation {
                    actor_principal_id: Some(principal_id),
                    resource_id: details.resource_ids.first().copied(),
                    reason: "reconciliation_evidence_changed",
                    replacement_preview_id: details.plan.preview_id,
                    replacement_preview_revision: details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
            return Err(error);
        }
        if let Err(error) = validate_reconciliation_apply_approval(&tx, &details, true).await {
            invalidate_plan_approvals_in(
                &tx,
                tenant_id,
                plan_id,
                ApprovalInvalidation {
                    actor_principal_id: Some(principal_id),
                    resource_id: details.resource_ids.first().copied(),
                    reason: "principal_or_approval_authority_changed",
                    replacement_preview_id: details.plan.preview_id,
                    replacement_preview_revision: details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
            return Err(error);
        }
    }
    ensure_reconciliation_apply_deferred(&details.plan, phase, false)?;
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
        device_commands: BTreeMap::new(),
    };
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
    // Match Job Recovery's Job-first order, then lock WorkPlan, matching
    // Maintenance owner roots, Task, Operation Plan, sorted Resources, and
    // finally the Resource Execution Registry.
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
    if claim.cancel_requested && !job_operation_phase_continues_after_cancellation(phase) {
        return Err(OperationsError::Conflict(
            "Job cancellation was requested before Operations handoff",
        ));
    }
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
    let stored_digest = details
        .plan
        .plan_digest
        .as_deref()
        .ok_or(OperationsError::Conflict(
            "the supplied plan digest is stale",
        ))?;
    let calculated_digest = plan_digest(
        &details.plan,
        &details.resource_ids,
        &details.plan.adapter_preview,
        &details.plan.capabilities,
        &details.plan.preconditions,
    )?;
    if calculated_digest != stored_digest {
        if details.plan.reconciliation_id.is_some() {
            invalidate_plan_approvals_in(
                &tx,
                lease.tenant_id,
                plan_id,
                ApprovalInvalidation {
                    actor_principal_id: None,
                    resource_id: details.resource_ids.first().copied(),
                    reason: "plan_content_changed",
                    replacement_preview_id: details.plan.preview_id,
                    replacement_preview_revision: details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
        }
        return Err(OperationsError::Conflict(
            "saved Plan content no longer matches its immutable digest",
        ));
    }
    if stored_digest != digest {
        return Err(OperationsError::Conflict(
            "the supplied plan digest is stale",
        ));
    }
    let preview_active: Option<Exists> = fetch_one(
        &tx,
        "SELECT (expires_at IS NOT NULL AND expires_at>clock_timestamp()) AS exists \
         FROM operation_plans WHERE tenant_id=$1 AND id=$2",
        vec![lease.tenant_id.into(), plan_id.into()],
    )
    .await?;
    if !preview_active.is_some_and(|row| row.exists) {
        if details.plan.reconciliation_id.is_some() {
            invalidate_plan_approvals_in(
                &tx,
                lease.tenant_id,
                plan_id,
                ApprovalInvalidation {
                    actor_principal_id: None,
                    resource_id: details.resource_ids.first().copied(),
                    reason: "preview_expired",
                    replacement_preview_id: details.plan.preview_id,
                    replacement_preview_revision: details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
        }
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
            let mut invalidation_reason = "approval_not_current";
            let approved = if details.plan.reconciliation_id.is_some() {
                match validate_reconciliation_apply_approval(&tx, &details, false).await {
                    Ok(()) => true,
                    Err(OperationsError::PermissionDenied) => {
                        invalidation_reason = "principal_or_approval_authority_changed";
                        false
                    }
                    Err(error) if is_approval_state_failure(&error) => false,
                    Err(error) => return Err(error),
                }
            } else {
                details.approvals.iter().any(|approval| {
                    approval.currently_valid
                        && approval.decision == "approved"
                        && approval.plan_digest == digest
                        && approval.approver_principal_id != details.plan.requested_by_principal_id
                        && Some(approval.preview_id) == details.plan.preview_id
                        && approval.preview_revision == details.plan.preview_revision
                })
            };
            if !approved || details.plan.status != "approved" {
                if details.plan.reconciliation_id.is_some() {
                    invalidate_plan_approvals_in(
                        &tx,
                        lease.tenant_id,
                        plan_id,
                        ApprovalInvalidation {
                            actor_principal_id: None,
                            resource_id: details.resource_ids.first().copied(),
                            reason: invalidation_reason,
                            replacement_preview_id: details.plan.preview_id,
                            replacement_preview_revision: details.plan.preview_revision,
                        },
                    )
                    .await?;
                    tx.commit().await?;
                }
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
    }

    // Resource rows serialize Job / direct Operations acquisition. The
    // Registry check happens only after these locks have been acquired.
    lock_resources(&tx, lease.tenant_id, &details.resource_ids).await?;
    ensure_resources(&tx, lease.tenant_id, &details.resource_ids).await?;
    for resource_id in &details.resource_ids {
        let maintenance: Option<ActiveMaintenanceRoot> = fetch_one(
            &tx,
            "SELECT m.id FROM maintenances m JOIN protection_request_owners owner \
               ON owner.tenant_id=m.tenant_id AND owner.maintenance_owner_root_id=m.id AND owner.owner_kind='maintenance' \
             JOIN protection_requests request ON request.tenant_id=owner.tenant_id AND request.id=owner.protection_request_id \
             WHERE m.tenant_id=$1 AND m.work_plan_id=$2 AND m.resource_id=$3 AND m.status='active' \
               AND request.status='active' AND request.effective_from<=clock_timestamp() \
               AND (request.expires_at IS NULL OR request.expires_at>clock_timestamp()) \
             ORDER BY m.id LIMIT 1",
            vec![
                lease.tenant_id.into(),
                binding.work_plan_id.into(),
                (*resource_id).into(),
            ],
        )
        .await?;
        let protection_action = if maintenance.is_some() {
            "maintenance:execute"
        } else {
            action
        };
        if let Err(error) =
            ensure_action_allowed(&tx, lease.tenant_id, &[*resource_id], protection_action).await
        {
            if phase == "apply"
                && details.plan.reconciliation_id.is_some()
                && is_approval_state_failure(&error)
            {
                invalidate_plan_approvals_in(
                    &tx,
                    lease.tenant_id,
                    plan_id,
                    ApprovalInvalidation {
                        actor_principal_id: None,
                        resource_id: Some(*resource_id),
                        reason: "resource_protection_changed",
                        replacement_preview_id: details.plan.preview_id,
                        replacement_preview_revision: details.plan.preview_revision,
                    },
                )
                .await?;
                tx.commit().await?;
            }
            return Err(error);
        }
    }
    if phase == "apply" && details.plan.reconciliation_id.is_some() {
        if let Err(error) = validate_reconciliation_mtu_evidence(&tx, &details, true).await {
            invalidate_plan_approvals_in(
                &tx,
                lease.tenant_id,
                plan_id,
                ApprovalInvalidation {
                    actor_principal_id: None,
                    resource_id: details.resource_ids.first().copied(),
                    reason: "reconciliation_evidence_changed",
                    replacement_preview_id: details.plan.preview_id,
                    replacement_preview_revision: details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
            return Err(error);
        }
        if let Err(error) = validate_reconciliation_apply_approval(&tx, &details, true).await {
            invalidate_plan_approvals_in(
                &tx,
                lease.tenant_id,
                plan_id,
                ApprovalInvalidation {
                    actor_principal_id: None,
                    resource_id: details.resource_ids.first().copied(),
                    reason: "principal_or_approval_authority_changed",
                    replacement_preview_id: details.plan.preview_id,
                    replacement_preview_revision: details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
            return Err(error);
        }
    }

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
    let authorization_snapshot = match authorization_target_snapshot(
        &tx,
        lease.tenant_id,
        &details.plan.adapter_id,
        phase != "verify",
        &details.resource_ids,
        &authorization_ids,
    )
    .await
    {
        Ok(snapshot) => snapshot,
        Err(error) => {
            if phase == "apply" && details.plan.reconciliation_id.is_some() {
                invalidate_plan_approvals_in(
                    &tx,
                    lease.tenant_id,
                    plan_id,
                    ApprovalInvalidation {
                        actor_principal_id: None,
                        resource_id: details.resource_ids.first().copied(),
                        reason: "authorization_changed",
                        replacement_preview_id: details.plan.preview_id,
                        replacement_preview_revision: details.plan.preview_revision,
                    },
                )
                .await?;
                tx.commit().await?;
            }
            return Err(error);
        }
    };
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
        if phase == "apply" && details.plan.reconciliation_id.is_some() {
            invalidate_plan_approvals_in(
                &tx,
                lease.tenant_id,
                plan_id,
                ApprovalInvalidation {
                    actor_principal_id: None,
                    resource_id: details.resource_ids.first().copied(),
                    reason: "authorization_changed",
                    replacement_preview_id: details.plan.preview_id,
                    replacement_preview_revision: details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
        }
        return Err(OperationsError::Conflict(
            "a Discovery authorization target changed after Preview; generate a new Preview",
        ));
    }
    if phase == "apply" {
        validate_bridge_vlan_inventory_binding(
            &tx,
            &details,
            &authorization_snapshot.targets,
            true,
        )
        .await?;
        validate_static_route_inventory_binding(
            &tx,
            &details,
            &authorization_snapshot.targets,
            true,
        )
        .await?;
    }
    let reconciliation_job_binding_valid =
        if phase == "apply" && details.plan.reconciliation_id.is_some() {
            validate_reconciliation_job_task_binding(
                &tx,
                &details,
                lease,
                binding.work_plan_id,
                binding.task_id,
            )
            .await?;
            true
        } else {
            false
        };
    ensure_reconciliation_apply_deferred(&details.plan, phase, reconciliation_job_binding_valid)?;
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
        device_commands: BTreeMap::new(),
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
    #[cfg(feature = "test-core-harness")]
    crate::test_support::core_crash_adapter::wait_after_job_operation_handoff(
        lease.tenant_id,
        plan_id,
        run_id,
        phase,
        lease.job_id,
        lease.attempt_number,
        lease.generation,
        &details.resource_ids,
    )
    .await
    .map_err(OperationsError::Adapter)?;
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
        let expected_digest = precondition_state_digest(expected_state)?;
        let current_digest = precondition_state_digest(&current)?;
        if expected_digest != current_digest {
            let expected_fields = expected_state
                .as_object()
                .map(|value| value.keys().cloned().collect::<BTreeSet<_>>())
                .unwrap_or_default();
            let current_fields = current
                .as_object()
                .map(|value| value.keys().cloned().collect::<BTreeSet<_>>())
                .unwrap_or_default();
            let changed_fields = expected_fields
                .union(&current_fields)
                .filter(|field| expected_state.get(*field) != current.get(*field))
                .cloned()
                .collect::<Vec<_>>();
            let mut changed_paths = Vec::new();
            collect_changed_json_paths(expected_state, &current, "", &mut changed_paths);
            tracing::warn!(
                resource_id = %resource_id,
                expected_digest = %expected_digest,
                current_digest = %current_digest,
                ?changed_fields,
                ?changed_paths,
                "Adapter state changed after the saved Preview"
            );
            return Err(OperationsError::Conflict(
                "device state changed after preview; create a new preview before applying",
            ));
        }
    }
    Ok(())
}

fn precondition_state_digest(state: &JsonValue) -> Result<String, OperationsError> {
    let mut stable_state = state.clone();
    // Linux bridge link details include runtime countdowns (for example
    // gc_timer and hello_timer). They naturally change between Preview and
    // Apply even when no configuration changed, so exclude those fields from
    // the optimistic precondition while retaining the stable bridge config.
    for collection in ["interfaces", "bridges"] {
        let Some(items) = stable_state
            .get_mut(collection)
            .and_then(JsonValue::as_array_mut)
        else {
            continue;
        };
        for item in items {
            let is_bridge = item.get("kind").and_then(JsonValue::as_str) == Some("bridge");
            if !is_bridge {
                continue;
            }
            if let Some(info) = item.get_mut("info").and_then(JsonValue::as_object_mut) {
                for field in [
                    "gc_timer",
                    "hello_timer",
                    "tcn_timer",
                    "topology_change_timer",
                ] {
                    info.remove(field);
                }
            }
        }
    }
    json_digest(&stable_state)
}

fn collect_changed_json_paths(
    expected: &JsonValue,
    current: &JsonValue,
    path: &str,
    changed: &mut Vec<String>,
) {
    match (expected, current) {
        (JsonValue::Object(expected), JsonValue::Object(current)) => {
            let keys = expected
                .keys()
                .chain(current.keys())
                .collect::<BTreeSet<_>>();
            for key in keys {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                match (expected.get(key), current.get(key)) {
                    (Some(expected), Some(current)) => {
                        collect_changed_json_paths(expected, current, &child_path, changed);
                    }
                    _ => changed.push(child_path),
                }
            }
        }
        (JsonValue::Array(expected), JsonValue::Array(current)) => {
            if expected.len() != current.len() {
                changed.push(format!("{path}.length"));
            }
            for (index, (expected, current)) in expected.iter().zip(current).enumerate() {
                collect_changed_json_paths(expected, current, &format!("{path}[{index}]"), changed);
            }
        }
        _ if expected != current => changed.push(path.to_owned()),
        _ => {}
    }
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
            "SELECT id,resource_id FROM operation_plan_steps WHERE tenant_id = $1 AND plan_id = $2 AND ordinal = $3",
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
        if let Some(resource_id) = step.resource_id
            && matches!(phase, "apply" | "rollback")
            && active.plan.adapter_id == "linux-native"
        {
            let command_status = if status == "succeeded" {
                "succeeded"
            } else if result
                .error
                .as_deref()
                .is_some_and(|message| message.to_ascii_lowercase().contains("indeterminate"))
            {
                "unknown"
            } else {
                "failed"
            };
            let command_result_digest = json_digest(&result.result)?;
            let command_summary: String = result
                .error
                .as_deref()
                .unwrap_or_else(|| {
                    if status == "succeeded" {
                        "Device Agent command completed"
                    } else {
                        "Device Agent command did not complete"
                    }
                })
                .chars()
                .take(512)
                .collect();
            let updated = execute(
                &tx,
                "UPDATE operation_device_commands SET status=$5,result_digest=$6,result_summary=$7,updated_at=clock_timestamp() \
                 WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3 AND phase=$4",
                vec![tenant_id.into(),run_id.into(),resource_id.into(),phase.into(),command_status.into(),command_result_digest.into(),command_summary.into()],
            ).await?;
            if updated.rows_affected() != 1 {
                return Err(OperationsError::Conflict(
                    "the Resource Device Agent command result could not be matched to its persisted operation identity",
                ));
            }
        }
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
    resource_id: Option<Uuid>,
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
    request: Option<&mut AdapterExecutionRequest>,
) -> Result<(), OperationsError> {
    if let Some(lease) = active.job_lease.as_ref() {
        return mark_job_external_start(db, active, lease, request).await;
    }
    let tx = db.begin().await?;
    let plan_guard: Option<PlanRunGuard> = fetch_one(
        &tx,
        "SELECT id FROM operation_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![active.plan.tenant_id.into(), active.plan.id.into()],
    )
    .await?;
    if plan_guard.is_none() {
        return Err(OperationsError::NotFound);
    }
    let current_details = get_plan(&tx, active.plan.tenant_id, active.plan.id).await?;
    let digest = validate_digest(&active.request.plan_digest)?;
    if current_details.plan.plan_digest.as_deref() != Some(digest.as_str())
        || plan_digest(
            &current_details.plan,
            &current_details.resource_ids,
            &current_details.plan.adapter_preview,
            &current_details.plan.capabilities,
            &current_details.plan.preconditions,
        )? != digest
    {
        if active.plan.reconciliation_id.is_some() {
            invalidate_plan_approvals_in(
                &tx,
                active.plan.tenant_id,
                active.plan.id,
                ApprovalInvalidation {
                    actor_principal_id: Some(active.request.actor_principal_id),
                    resource_id: active.resource_ids.first().copied(),
                    reason: "plan_content_changed",
                    replacement_preview_id: current_details.plan.preview_id,
                    replacement_preview_revision: current_details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
        }
        return Err(OperationsError::Conflict(
            "Operation Plan content or digest changed before the external-effect boundary",
        ));
    }
    let preview_active: Option<Exists> = fetch_one(
        &tx,
        "SELECT (expires_at IS NOT NULL AND expires_at>clock_timestamp()) AS exists \
         FROM operation_plans WHERE tenant_id=$1 AND id=$2",
        vec![active.plan.tenant_id.into(), active.plan.id.into()],
    )
    .await?;
    if !preview_active.is_some_and(|row| row.exists) {
        if active.plan.reconciliation_id.is_some() {
            invalidate_plan_approvals_in(
                &tx,
                active.plan.tenant_id,
                active.plan.id,
                ApprovalInvalidation {
                    actor_principal_id: Some(active.request.actor_principal_id),
                    resource_id: active.resource_ids.first().copied(),
                    reason: "preview_expired",
                    replacement_preview_id: current_details.plan.preview_id,
                    replacement_preview_revision: current_details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
        }
        return Err(OperationsError::Conflict(
            "the Plan Preview expired before the external operation boundary",
        ));
    }
    lock_resources(&tx, active.plan.tenant_id, &active.resource_ids).await?;
    if active.phase == "apply" && current_details.plan.reconciliation_id.is_some() {
        if let Err(error) = validate_reconciliation_mtu_evidence(&tx, &current_details, true).await
        {
            invalidate_plan_approvals_in(
                &tx,
                active.plan.tenant_id,
                active.plan.id,
                ApprovalInvalidation {
                    actor_principal_id: Some(active.request.actor_principal_id),
                    resource_id: active.resource_ids.first().copied(),
                    reason: "reconciliation_evidence_changed",
                    replacement_preview_id: current_details.plan.preview_id,
                    replacement_preview_revision: current_details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
            return Err(error);
        }
        if let Err(error) =
            validate_reconciliation_apply_approval(&tx, &current_details, true).await
        {
            invalidate_plan_approvals_in(
                &tx,
                active.plan.tenant_id,
                active.plan.id,
                ApprovalInvalidation {
                    actor_principal_id: Some(active.request.actor_principal_id),
                    resource_id: active.resource_ids.first().copied(),
                    reason: "principal_or_approval_authority_changed",
                    replacement_preview_id: current_details.plan.preview_id,
                    replacement_preview_revision: current_details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
            return Err(error);
        }
        if let Err(error) = ensure_action_allowed(
            &tx,
            active.plan.tenant_id,
            &active.resource_ids,
            "operations:apply",
        )
        .await
        {
            invalidate_plan_approvals_in(
                &tx,
                active.plan.tenant_id,
                active.plan.id,
                ApprovalInvalidation {
                    actor_principal_id: Some(active.request.actor_principal_id),
                    resource_id: active.resource_ids.first().copied(),
                    reason: "resource_protection_changed",
                    replacement_preview_id: current_details.plan.preview_id,
                    replacement_preview_revision: current_details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
            return Err(error);
        }
    }
    let authorization_snapshot = match authorization_target_snapshot(
        &tx,
        active.plan.tenant_id,
        &active.plan.adapter_id,
        active.phase != "verify",
        &active.resource_ids,
        &active.request.plan.authorization_ids,
    )
    .await
    {
        Ok(snapshot) => snapshot,
        Err(error) => {
            if active.phase == "apply" && current_details.plan.reconciliation_id.is_some() {
                invalidate_plan_approvals_in(
                    &tx,
                    active.plan.tenant_id,
                    active.plan.id,
                    ApprovalInvalidation {
                        actor_principal_id: Some(active.request.actor_principal_id),
                        resource_id: active.resource_ids.first().copied(),
                        reason: "authorization_changed",
                        replacement_preview_id: current_details.plan.preview_id,
                        replacement_preview_revision: current_details.plan.preview_revision,
                    },
                )
                .await?;
                tx.commit().await?;
            }
            return Err(error);
        }
    };
    let expected_fingerprints: BTreeMap<Uuid, String> = active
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
    if authorization_snapshot.fingerprints != expected_fingerprints
        || authorization_snapshot.targets != active.request.plan.authorization_targets
    {
        if active.phase == "apply" && current_details.plan.reconciliation_id.is_some() {
            invalidate_plan_approvals_in(
                &tx,
                active.plan.tenant_id,
                active.plan.id,
                ApprovalInvalidation {
                    actor_principal_id: Some(active.request.actor_principal_id),
                    resource_id: active.resource_ids.first().copied(),
                    reason: "authorization_changed",
                    replacement_preview_id: current_details.plan.preview_id,
                    replacement_preview_revision: current_details.plan.preview_revision,
                },
            )
            .await?;
            tx.commit().await?;
        }
        return Err(OperationsError::Conflict(
            "a Discovery authorization changed before the external operation boundary; generate a new Preview",
        ));
    }
    if active.phase == "apply" {
        validate_bridge_vlan_inventory_binding(
            &tx,
            &current_details,
            &authorization_snapshot.targets,
            true,
        )
        .await?;
        validate_static_route_inventory_binding(
            &tx,
            &current_details,
            &authorization_snapshot.targets,
            true,
        )
        .await?;
    }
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
    if let Some(request) = request {
        prepare_device_command_set(&tx, active, request).await?;
    }
    tx.commit().await?;
    Ok(())
}

#[derive(FromQueryResult)]
struct DeviceCommandOwnerGeneration {
    resource_id: Uuid,
    ownership_generation: i64,
}

#[derive(FromQueryResult)]
struct PreviousDeviceApplyCommand {
    operation_id: Uuid,
}

async fn prepare_device_command_set(
    tx: &impl ConnectionTrait,
    active: &ActiveRun,
    request: &mut AdapterExecutionRequest,
) -> Result<(), OperationsError> {
    if request.plan.adapter_id != "linux-native"
        || !matches!(active.phase.as_str(), "apply" | "rollback")
    {
        return Ok(());
    }

    let owners: Vec<DeviceCommandOwnerGeneration> = fetch_all(
        tx,
        "SELECT resource_id,ownership_generation FROM resource_execution_ownerships \
         WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2 \
           AND state='active' ORDER BY resource_id",
        vec![active.plan.tenant_id.into(), active.id.into()],
    )
    .await?;
    if owners.len() != active.resource_ids.len()
        || owners
            .iter()
            .map(|owner| owner.resource_id)
            .collect::<Vec<_>>()
            != active.resource_ids
    {
        return Err(OperationsError::Conflict(
            "the complete Resource ownership generation set is required before Device Agent dispatch",
        ));
    }

    let mut fences = BTreeMap::new();
    for owner in owners {
        let step: Option<StepId> = fetch_one(
            tx,
            "SELECT id,resource_id FROM operation_plan_steps WHERE tenant_id=$1 AND plan_id=$2 \
               AND resource_id=$3 ORDER BY ordinal LIMIT 1",
            vec![
                active.plan.tenant_id.into(),
                active.plan.id.into(),
                owner.resource_id.into(),
            ],
        )
        .await?;
        let step = step.ok_or(OperationsError::Conflict(
            "each Device Agent target must have a Resource-scoped Plan step",
        ))?;
        let config = crate::device_agent::DeviceAgentClientConfig::load(
            active.plan.tenant_id,
            owner.resource_id,
        )
        .map_err(|_| {
            OperationsError::Conflict(
                "a matching per-Resource Device Agent enrollment config is required before mutation",
            )
        })?;
        let intent = device_agent_intent_for_phase(request, owner.resource_id, &active.phase)?;
        let intent_digest = json_digest(&intent)?;
        let retries_operation_id = if active.phase == "apply" {
            let previous: Option<PreviousDeviceApplyCommand> = fetch_one(
                tx,
                "SELECT operation_id FROM operation_device_commands \
                 WHERE tenant_id=$1 AND plan_id=$2 AND resource_id=$3 AND phase='apply' \
                   AND status='failed' AND resolution_decision='confirmed_not_applied' \
                   AND plan_digest=$4 AND intent_digest=$5 \
                 ORDER BY created_at DESC LIMIT 1",
                vec![
                    active.plan.tenant_id.into(),
                    active.plan.id.into(),
                    owner.resource_id.into(),
                    active.request.plan_digest.clone().into(),
                    intent_digest.clone().into(),
                ],
            )
            .await?;
            previous.map(|previous| previous.operation_id)
        } else {
            None
        };
        let compensates_operation_id = if active.phase == "rollback" {
            let previous: Option<PreviousDeviceApplyCommand> = fetch_one(
                tx,
                "SELECT operation_id FROM operation_device_commands \
                 WHERE tenant_id=$1 AND plan_id=$2 AND resource_id=$3 AND phase='apply' \
                   AND status='succeeded' AND plan_digest=$4 \
                 ORDER BY created_at DESC LIMIT 1",
                vec![
                    active.plan.tenant_id.into(),
                    active.plan.id.into(),
                    owner.resource_id.into(),
                    active.request.plan_digest.clone().into(),
                ],
            )
            .await?;
            Some(previous.ok_or(OperationsError::Conflict(
                "Rollback requires a successfully completed, fenced Apply command for every Resource",
            ))?.operation_id)
        } else {
            None
        };
        let operation_id = Uuid::new_v4();
        execute(
            tx,
            "INSERT INTO operation_device_commands \
             (tenant_id,plan_id,run_id,resource_id,plan_step_id,operation_id,phase,ownership_generation, \
              device_identity,device_epoch,plan_digest,intent_digest,compensates_operation_id,retries_operation_id,status) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,'dispatching')",
            vec![
                active.plan.tenant_id.into(),
                active.plan.id.into(),
                active.id.into(),
                owner.resource_id.into(),
                step.id.into(),
                operation_id.into(),
                active.phase.clone().into(),
                owner.ownership_generation.into(),
                config.device_identity.into(),
                config.device_epoch.into(),
                active.request.plan_digest.clone().into(),
                intent_digest.clone().into(),
                compensates_operation_id.into(),
                retries_operation_id.into(),
            ],
        )
        .await?;
        fences.insert(
            owner.resource_id,
            DeviceCommandFence {
                operation_run_id: active.id,
                operation_id,
                step_id: step.id,
                device_identity: config.device_identity,
                device_epoch: config.device_epoch,
                ownership_generation: owner.ownership_generation,
                plan_digest: active.request.plan_digest.clone(),
                intent_digest,
                phase: active.phase.clone(),
                actor_principal_id: request.actor_principal_id,
                compensates_operation_id,
                retries_operation_id,
            },
        );
    }
    request.device_commands = fences;
    Ok(())
}

fn device_agent_intent_for_phase(
    request: &AdapterExecutionRequest,
    resource_id: Uuid,
    phase: &str,
) -> Result<JsonValue, OperationsError> {
    let target = &request.plan.desired_state;
    let action =
        target
            .get("action")
            .and_then(JsonValue::as_str)
            .ok_or(OperationsError::Conflict(
                "Linux Device Agent requires an explicit supported action",
            ))?;
    let authorized_target = request
        .plan
        .authorization_targets
        .get(&resource_id)
        .and_then(JsonValue::as_object);
    let interface = authorized_target
        .and_then(|target| target.get("interface"))
        .or_else(|| target.get("interface"))
        .and_then(JsonValue::as_str)
        .ok_or(OperationsError::Conflict(
            "Linux Device Agent requires an explicit Resource-scoped interface",
        ))?;
    let mut intent = serde_json::Map::new();
    intent.insert("action".into(), json!(action));
    intent.insert("interface".into(), json!(interface));

    if phase == "apply" {
        if matches!(action, "add_static_route" | "remove_static_route") {
            let plan = StaticRoutePlan::parse(target).map_err(|_| {
                OperationsError::Conflict("Static Route Apply Plan does not match the typed schema")
            })?;
            return Ok(plan.agent_intent());
        }
        if action == "set_bridge_vlan_membership" {
            for field in ["bridge_interface", "vlan_id", "present", "tagged", "pvid"] {
                let value = target.get(field).cloned().ok_or(OperationsError::Conflict(
                    "Bridge VLAN membership Plan is missing a required typed field",
                ))?;
                intent.insert(field.into(), value);
            }
            return Ok(JsonValue::Object(intent));
        }
        let field = match action {
            "set_mtu" => "mtu",
            "set_link_state" => "state",
            "add_address" | "remove_address" => "address",
            "add_bridge_vlan" | "remove_bridge_vlan" => "vlan_id",
            "set_bridge_vlan_filtering" => "enabled",
            _ => {
                return Err(OperationsError::Conflict(
                    "Linux Device Agent does not implement this Apply action",
                ));
            }
        };
        let value = target.get(field).cloned().ok_or(OperationsError::Conflict(
            "Linux Device Agent Apply intent is missing a required action value",
        ))?;
        intent.insert(field.into(), value);
        if action == "add_address" {
            for optional in ["scope", "label"] {
                if let Some(value) = target.get(optional) {
                    intent.insert(optional.into(), value.clone());
                }
            }
        }
        return Ok(JsonValue::Object(intent));
    }

    if matches!(action, "add_static_route" | "remove_static_route") {
        let backups = request
            .backup_payloads
            .as_ref()
            .and_then(JsonValue::as_object)
            .ok_or(OperationsError::Conflict(
                "Static Route Rollback requires the stored Backup payload set",
            ))?;
        let backup = backups
            .get(&resource_id.to_string())
            .ok_or(OperationsError::Conflict(
                "Static Route Rollback Backup is missing for the Resource",
            ))?;
        return crate::adapters::LinuxNativeAdapter::rollback_agent_intent(target, backup).map_err(
            |_| OperationsError::Conflict("Static Route Rollback Backup is unsafe or incomplete"),
        );
    }

    if matches!(action, "add_address" | "remove_address") {
        let backups = request
            .backup_payloads
            .as_ref()
            .and_then(JsonValue::as_object)
            .ok_or(OperationsError::Conflict(
                "Address Rollback requires the stored backup payload set",
            ))?;
        let backup = backups
            .get(&resource_id.to_string())
            .ok_or(OperationsError::Conflict(
                "Address Rollback backup is missing for a Resource",
            ))?;
        return crate::adapters::LinuxNativeAdapter::rollback_agent_intent(target, backup).map_err(
            |_| OperationsError::Conflict("Address Rollback backup is unsafe or incomplete"),
        );
    }

    let backups = request
        .backup_payloads
        .as_ref()
        .and_then(JsonValue::as_object)
        .ok_or(OperationsError::Conflict(
            "Linux Device Agent Rollback requires the stored backup payload set",
        ))?;
    let backup = backups
        .get(&resource_id.to_string())
        .ok_or(OperationsError::Conflict(
            "Linux Device Agent Rollback backup is missing for a Resource",
        ))?;
    let interfaces = backup
        .pointer("/state/interfaces")
        .and_then(JsonValue::as_array)
        .ok_or(OperationsError::Conflict(
            "Linux Device Agent Rollback backup has no interface snapshot",
        ))?;
    let previous = interfaces
        .iter()
        .find(|item| item.get("ifname").and_then(JsonValue::as_str) == Some(interface))
        .ok_or(OperationsError::Conflict(
            "Linux Device Agent Rollback snapshot does not contain the target interface",
        ))?;
    let (field, value) = match action {
        "set_mtu" => (
            "mtu",
            previous
                .get("mtu")
                .cloned()
                .ok_or(OperationsError::Conflict(
                    "Linux Device Agent Rollback snapshot has no previous MTU",
                ))?,
        ),
        "set_link_state" => {
            let flags = previous.get("flags").and_then(JsonValue::as_array).ok_or(
                OperationsError::Conflict(
                    "Linux Device Agent Rollback snapshot has no previous link flags",
                ),
            )?;
            let state = if flags.iter().any(|flag| flag.as_str() == Some("UP")) {
                "up"
            } else {
                "down"
            };
            ("state", json!(state))
        }
        "set_bridge_vlan_filtering" => {
            let enabled = previous
                .pointer("/linkinfo/info_data/vlan_filtering")
                .and_then(|value| {
                    value
                        .as_bool()
                        .or_else(|| value.as_u64().map(|enabled| enabled != 0))
                })
                .ok_or(OperationsError::Conflict(
                    "Linux Device Agent Rollback snapshot has no previous Bridge VLAN filtering state",
                ))?;
            ("enabled", json!(enabled))
        }
        "set_bridge_vlan_membership" => {
            let bridge_interface = target
                .get("bridge_interface")
                .and_then(JsonValue::as_str)
                .filter(|value| !value.is_empty() && *value != interface)
                .ok_or(OperationsError::Conflict(
                    "Bridge VLAN Rollback Plan has no valid bridge_interface",
                ))?;
            let vlan_id = target
                .get("vlan_id")
                .and_then(JsonValue::as_u64)
                .filter(|value| (1..=4094).contains(value))
                .ok_or(OperationsError::Conflict(
                    "Bridge VLAN Rollback Plan has no valid VLAN ID",
                ))?;
            let interfaces = backup
                .pointer("/state/interfaces")
                .and_then(JsonValue::as_array)
                .ok_or(OperationsError::Conflict(
                    "Bridge VLAN Rollback backup has no interface snapshot",
                ))?;
            let bridge_exists = interfaces.iter().any(|item| {
                item.get("ifname").and_then(JsonValue::as_str) == Some(bridge_interface)
                    && item
                        .pointer("/linkinfo/info_kind")
                        .and_then(JsonValue::as_str)
                        == Some("bridge")
            });
            let port_is_member = interfaces.iter().any(|item| {
                item.get("ifname").and_then(JsonValue::as_str) == Some(interface)
                    && item.get("master").and_then(JsonValue::as_str) == Some(bridge_interface)
            });
            if !bridge_exists || !port_is_member {
                return Err(OperationsError::Conflict(
                    "Bridge VLAN Rollback backup does not prove the selected Bridge port binding",
                ));
            }
            let bridge_vlans = backup
                .pointer("/state/bridge_vlans")
                .and_then(JsonValue::as_array)
                .ok_or(OperationsError::Conflict(
                    "Bridge VLAN Rollback backup has no VLAN membership snapshot",
                ))?;
            let mut rows = bridge_vlans
                .iter()
                .filter(|row| row.get("ifname").and_then(JsonValue::as_str) == Some(interface));
            let previous_row = rows.next();
            if rows.next().is_some() {
                return Err(OperationsError::Conflict(
                    "Bridge VLAN Rollback backup contains duplicate port rows",
                ));
            }
            let mut entries = previous_row
                .map(|row| {
                    row.get("vlans")
                        .and_then(JsonValue::as_array)
                        .ok_or(OperationsError::Conflict(
                            "Bridge VLAN Rollback port row has no VLAN list",
                        ))
                })
                .transpose()?
                .into_iter()
                .flatten()
                .filter(|entry| {
                    entry
                        .get("vlan")
                        .or_else(|| entry.get("vlan_id"))
                        .and_then(JsonValue::as_u64)
                        == Some(vlan_id)
                });
            let previous_entry = entries.next();
            if entries.next().is_some() {
                return Err(OperationsError::Conflict(
                    "Bridge VLAN Rollback backup contains duplicate VLAN entries",
                ));
            }
            let (present, tagged, pvid) = if let Some(entry) = previous_entry {
                let flags = match entry.get("flags") {
                    None | Some(JsonValue::Null) => &[][..],
                    Some(JsonValue::Array(flags)) => flags.as_slice(),
                    Some(_) => {
                        return Err(OperationsError::Conflict(
                            "Bridge VLAN Rollback backup has malformed VLAN flags",
                        ));
                    }
                };
                let untagged = flags
                    .iter()
                    .any(|flag| flag.as_str() == Some("Egress Untagged"));
                let pvid = flags.iter().any(|flag| flag.as_str() == Some("PVID"));
                if pvid && !untagged {
                    return Err(OperationsError::Conflict(
                        "Bridge VLAN Rollback backup contains an invalid tagged PVID",
                    ));
                }
                (true, !untagged, pvid)
            } else {
                (false, true, false)
            };
            let mut previous_pvid_vlan_ids = Vec::new();
            if let Some(row) = previous_row {
                let vlan_entries = row.get("vlans").and_then(JsonValue::as_array).ok_or(
                    OperationsError::Conflict("Bridge VLAN Rollback port row has no VLAN list"),
                )?;
                for entry in vlan_entries {
                    let flags = match entry.get("flags") {
                        None | Some(JsonValue::Null) => &[][..],
                        Some(JsonValue::Array(flags)) => flags.as_slice(),
                        Some(_) => {
                            return Err(OperationsError::Conflict(
                                "Bridge VLAN Rollback backup has malformed VLAN flags",
                            ));
                        }
                    };
                    let is_pvid = flags.iter().any(|flag| flag.as_str() == Some("PVID"));
                    if is_pvid {
                        let previous_vlan_id = entry
                            .get("vlan")
                            .or_else(|| entry.get("vlan_id"))
                            .and_then(JsonValue::as_u64)
                            .filter(|value| (1..=4094).contains(value))
                            .ok_or(OperationsError::Conflict(
                                "Bridge VLAN Rollback backup has an invalid previous PVID",
                            ))?;
                        if !flags
                            .iter()
                            .any(|flag| flag.as_str() == Some("Egress Untagged"))
                        {
                            return Err(OperationsError::Conflict(
                                "Bridge VLAN Rollback backup contains a tagged PVID",
                            ));
                        }
                        previous_pvid_vlan_ids.push(previous_vlan_id);
                    }
                }
            }
            if previous_pvid_vlan_ids.len() > 1 {
                return Err(OperationsError::Conflict(
                    "Bridge VLAN Rollback backup contains multiple PVID entries for one Port",
                ));
            }
            intent.insert("bridge_interface".into(), json!(bridge_interface));
            intent.insert("vlan_id".into(), json!(vlan_id));
            intent.insert("present".into(), json!(present));
            intent.insert("tagged".into(), json!(tagged));
            intent.insert("pvid".into(), json!(pvid));
            if let Some(previous_pvid_vlan_id) = previous_pvid_vlan_ids
                .first()
                .copied()
                .filter(|previous_pvid_vlan_id| *previous_pvid_vlan_id != vlan_id)
            {
                intent.insert("previous_pvid_vlan_id".into(), json!(previous_pvid_vlan_id));
            }
            return Ok(JsonValue::Object(intent));
        }
        _ => {
            return Err(OperationsError::Conflict(
                "Linux Device Agent Rollback currently supports MTU, link-state, and Bridge VLAN filtering restoration",
            ));
        }
    };
    intent.insert(field.into(), value);
    Ok(JsonValue::Object(intent))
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
    // Recovery claims Job / Attempt before touching WorkPlan-linked owners.
    // Take that lock first in every phase-boundary transaction, including
    // result persistence and completion, to keep one global lock order.
    let locked_claim: Option<JobOperationClaim> = fetch_one(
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
    let Some(locked_claim) = locked_claim else {
        return Err(OperationsError::Conflict(
            "the current Job Attempt lease was lost",
        ));
    };
    if locked_claim.cancel_requested && !allow_cancel {
        return Err(OperationsError::Conflict(
            "Job cancellation was requested before the next Operations phase",
        ));
    }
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
    // After the Job / Attempt lock, serialize WorkPlan, Maintenance roots and
    // Requests, Task, Operation Plan, sorted Resources, and the Registry.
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
    // The Job row remains locked by this transaction. Recheck the lease after
    // waiting on WorkPlan / Maintenance / Task rows so an expired lease cannot
    // cross a later external-effect boundary.
    let claim: Option<JobOperationClaim> = fetch_one(
        tx,
        "SELECT (job.cancel_requested_at IS NOT NULL) AS cancel_requested,job.lease_until \
         FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id \
           AND attempt.job_id=job.id AND attempt.attempt_number=$3 \
           AND attempt.lease_owner=$4 AND attempt.generation=$5 \
         WHERE job.tenant_id=$1 AND job.id=$2 AND job.status='running' \
           AND job.lease_owner=$4 AND job.generation=$5 AND job.lease_until>clock_timestamp() \
           AND attempt.status='running'",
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
    if active.plan.reconciliation_id.is_none() {
        auth::lock_policy_subject_for_execution(
            tx,
            lease.tenant_id,
            binding.requested_by_principal_id,
        )
        .await?;
    }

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
        "SELECT (expires_at IS NOT NULL AND expires_at>clock_timestamp()) AS exists \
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
            && details.plan.reconciliation_id.is_none()
            && !details.approvals.iter().any(|approval| {
                approval.currently_valid
                    && approval.decision == "approved"
                    && approval.plan_digest == digest
                    && approval.approver_principal_id != binding.requested_by_principal_id
                    && Some(approval.preview_id) == details.plan.preview_id
                    && approval.preview_revision == details.plan.preview_revision
            })
        {
            return Err(OperationsError::Conflict(
                "the current Plan digest has no approval from another Principal",
            ));
        }
        if details.plan.reconciliation_id.is_some() {
            validate_reconciliation_mtu_evidence(tx, &details, true).await?;
            validate_reconciliation_apply_approval(tx, &details, true).await?;
            validate_reconciliation_job_task_binding(
                tx,
                &details,
                lease,
                binding.work_plan_id,
                binding.task_id,
            )
            .await?;
            let current_principal: OperationsJobPrincipal = fetch_one(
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
            if current_principal.disabled || current_principal.kind != "user" {
                return Err(OperationsError::PermissionDenied);
            }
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
        active.phase != "verify",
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
    lock_current_job_run(
        &tx,
        active,
        lease,
        job_operation_phase_continues_after_cancellation(&active.phase),
    )
    .await?;
    if let Err(error) = revalidate_job_run_authority(&tx, active, lease).await {
        tx.rollback().await?;
        invalidate_reconciliation_approvals_after_abort(
            db,
            active,
            None,
            "execution_preconditions_changed",
        )
        .await?;
        return Err(error);
    }
    tx.commit().await?;
    Ok(())
}

async fn mark_job_external_start(
    db: &DatabaseConnection,
    active: &ActiveRun,
    lease: &crate::jobs::JobLease,
    request: Option<&mut AdapterExecutionRequest>,
) -> Result<(), OperationsError> {
    let tx = db.begin().await?;
    let current_lease_until = lock_current_job_run(
        &tx,
        active,
        lease,
        job_operation_phase_continues_after_cancellation(&active.phase),
    )
    .await?;
    if let Err(error) = revalidate_job_run_authority(&tx, active, lease).await {
        tx.rollback().await?;
        invalidate_reconciliation_approvals_after_abort(
            db,
            active,
            None,
            "execution_preconditions_changed",
        )
        .await?;
        return Err(error);
    }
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
    if let Some(request) = request {
        prepare_device_command_set(&tx, active, request).await?;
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
        execute(
            &tx,
            "UPDATE operation_device_commands SET status='indeterminate',updated_at=clock_timestamp() \
             WHERE tenant_id=$1 AND run_id=$2 AND status NOT IN ('succeeded','failed')",
            vec![active.plan.tenant_id.into(), active.id.into()],
        )
        .await?;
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
            "UPDATE operation_device_commands SET status='indeterminate',updated_at=clock_timestamp() \
             WHERE tenant_id=$1 AND run_id=$2 AND status NOT IN ('succeeded','failed')",
            vec![lease.tenant_id.into(), active.id.into()],
        )
        .await?;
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

#[derive(FromQueryResult)]
struct DeviceCommandResolutionTarget {
    resource_id: Uuid,
    operation_id: Uuid,
    device_identity: Uuid,
    device_epoch: Uuid,
    plan_step_id: Uuid,
    ownership_generation: i64,
    plan_digest: String,
    intent_digest: String,
    phase: String,
    compensates_operation_id: Option<Uuid>,
    retries_operation_id: Option<Uuid>,
    actor_principal_id: Uuid,
}

/// Reconcile every per-Resource Device Agent command before either a direct
/// Operation Run or a Job-origin Run can release its shared Resource owners.
/// The Agent calls intentionally happen before the surrounding Core
/// transaction commits; a retry is safe because Agent resolution is
/// idempotent for the same actor, decision, rationale, and evidence digest.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn reconcile_device_agent_commands(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    run_id: Uuid,
    resource_ids: &[Uuid],
    actor_principal_id: Uuid,
    resolution_id: Uuid,
    decision: &str,
    rationale: &str,
    evidence: &JsonValue,
) -> Result<(), OperationsError> {
    let device_commands: Vec<DeviceCommandResolutionTarget> = fetch_all(
        db,
        "SELECT command.resource_id,command.operation_id,command.device_identity,command.device_epoch, \
                command.plan_step_id,command.ownership_generation,command.plan_digest,command.intent_digest, \
                command.phase,command.compensates_operation_id,command.retries_operation_id, \
                run.started_by_principal_id AS actor_principal_id \
         FROM operation_device_commands command \
         JOIN operation_runs run ON run.tenant_id=command.tenant_id AND run.plan_id=command.plan_id AND run.id=command.run_id \
         WHERE command.tenant_id=$1 AND command.run_id=$2 ORDER BY command.resource_id",
        vec![tenant_id.into(), run_id.into()],
    )
    .await?;
    if device_commands.is_empty() {
        return Ok(());
    }
    if !matches!(
        decision,
        "confirmed_succeeded" | "confirmed_failed" | "confirmed_not_applied"
    ) {
        return Err(OperationsError::Conflict(
            "unsupported Operation Run decision for Device Agent reconciliation",
        ));
    }
    if device_commands.len() != resource_ids.len()
        || device_commands
            .iter()
            .map(|command| command.resource_id)
            .collect::<Vec<_>>()
            != resource_ids
    {
        return Err(OperationsError::Conflict(
            "the complete per-Resource Device Agent command set could not be verified; resolution is blocked",
        ));
    }
    if rationale.chars().count() > 1000 {
        return Err(OperationsError::Invalid(
            "Device Agent reconciliation rationale must be at most 1000 characters",
        ));
    }

    let agent_decision = if decision == "confirmed_succeeded" {
        "confirmed_succeeded"
    } else {
        "confirmed_not_applied"
    };
    let mut per_resource_decisions = BTreeMap::<Uuid, String>::new();
    if let Some(entries) = evidence.get("device_operation_resolutions") {
        let entries = entries.as_array().ok_or(OperationsError::Invalid(
            "evidence.device_operation_resolutions must be an array",
        ))?;
        if entries.len() > resource_ids.len() {
            return Err(OperationsError::Invalid(
                "evidence.device_operation_resolutions has too many entries",
            ));
        }
        for entry in entries {
            let resource_id = entry
                .get("resource_id")
                .and_then(JsonValue::as_str)
                .and_then(|value| Uuid::parse_str(value).ok())
                .ok_or(OperationsError::Invalid(
                    "each Device Agent resolution requires a valid resource_id",
                ))?;
            let resource_decision = entry
                .get("decision")
                .and_then(JsonValue::as_str)
                .filter(|decision| {
                    matches!(*decision, "confirmed_succeeded" | "confirmed_not_applied")
                })
                .ok_or(OperationsError::Invalid(
                    "each Device Agent resolution decision must be confirmed_succeeded or confirmed_not_applied",
                ))?;
            if per_resource_decisions
                .insert(resource_id, resource_decision.to_owned())
                .is_some()
            {
                return Err(OperationsError::Invalid(
                    "evidence.device_operation_resolutions must contain each Resource only once",
                ));
            }
        }
    }
    let evidence_digest = json_digest(evidence)?;
    let mut agent_states = Vec::with_capacity(device_commands.len());
    let mut consumed_resource_decisions = BTreeSet::new();
    for command in &device_commands {
        let config =
            crate::device_agent::DeviceAgentClientConfig::load(tenant_id, command.resource_id)
                .map_err(|_| {
                    OperationsError::Conflict(
                        "a Device Agent enrollment config is required to reconcile this Resource",
                    )
                })?;
        if config.device_identity != command.device_identity
            || config.device_epoch != command.device_epoch
        {
            return Err(OperationsError::Conflict(
                "Device Agent enrollment identity changed; Resource reconciliation is blocked",
            ));
        }
        let status = crate::device_agent::lookup_device_operation_status(
            &config,
            command.operation_id,
        )
        .await
        .map_err(|_| {
            OperationsError::Conflict(
                "Device Agent status could not be confirmed; Resource ownership remains Indeterminate",
            )
        })?;
        if let Some(status) = status.as_ref()
            && (status.operation_id != command.operation_id
                || status.operation_run_id != run_id
                || status.step_id != command.plan_step_id
                || status.tenant_id != tenant_id
                || status.resource_id != command.resource_id
                || status.device_epoch != command.device_epoch
                || status.ownership_generation != command.ownership_generation
                || status.plan_digest != command.plan_digest
                || status.intent_digest != command.intent_digest
                || status.phase != command.phase
                || status.compensates_operation_id != command.compensates_operation_id
                || status.retries_operation_id != command.retries_operation_id
                || status.actor_principal_id != command.actor_principal_id)
        {
            return Err(OperationsError::Conflict(
                "Device Agent status does not match the persisted Resource command identity and Fencing data",
            ));
        }
        match status.as_ref().map(|status| status.status.as_str()) {
            Some("succeeded") if decision == "confirmed_not_applied" => {
                return Err(OperationsError::Conflict(
                    "Device Agent reports a succeeded Resource; it cannot be resolved as not applied",
                ));
            }
            Some("failed") if decision == "confirmed_succeeded" => {
                return Err(OperationsError::Conflict(
                    "Device Agent reports a failed Resource; the Operation Run cannot be confirmed fully succeeded",
                ));
            }
            Some("accepted" | "running") => {
                return Err(OperationsError::Conflict(
                    "Device Agent command is still active; wait for a terminal or unknown status before reconciliation",
                ));
            }
            None if decision == "confirmed_succeeded" => {
                return Err(OperationsError::Conflict(
                    "Device Agent has no record for this operation; only a not-applied resolution is valid",
                ));
            }
            Some("unknown") => {
                let resource_decision = if decision == "confirmed_failed" {
                    let Some(resource_decision) = per_resource_decisions.get(&command.resource_id)
                    else {
                        return Err(OperationsError::Conflict(
                            "a failed partial Run requires an explicit per-Resource Agent decision for every unknown command in evidence.device_operation_resolutions",
                        ));
                    };
                    consumed_resource_decisions.insert(command.resource_id);
                    resource_decision.clone()
                } else {
                    agent_decision.to_owned()
                };
                agent_states.push((command, config, status, Some(resource_decision)));
            }
            Some("failed") => {
                // The Agent records `failed` only when validation or runtime
                // preconditions reject the command before dispatch. Ask it to
                // persist the human not-applied decision so a later Apply can
                // carry a verifiable retry link. A prior Core transaction may
                // also have committed this Agent decision before rolling back
                // its own Job Resolution. In that case, consume the matching
                // per-Resource evidence again so the same Resolution can be
                // retried with identical semantics.
                if decision == "confirmed_failed"
                    && per_resource_decisions
                        .get(&command.resource_id)
                        .is_some_and(|resource_decision| {
                            resource_decision == "confirmed_not_applied"
                        })
                {
                    consumed_resource_decisions.insert(command.resource_id);
                }
                agent_states.push((
                    command,
                    config,
                    status,
                    Some("confirmed_not_applied".to_owned()),
                ));
            }
            None | Some("succeeded") => {
                agent_states.push((command, config, status, None));
            }
            Some(_) => {
                return Err(OperationsError::Conflict(
                    "Device Agent returned an unsupported operation status; reconciliation is blocked",
                ));
            }
        }
    }
    if consumed_resource_decisions.len() != per_resource_decisions.len() {
        return Err(OperationsError::Invalid(
            "evidence.device_operation_resolutions must refer only to unknown or already not-applied Resource commands in a ConfirmFailed Resolution",
        ));
    }

    for (command, config, status, resource_decision) in agent_states {
        let needs_agent_resolution = status.as_ref().is_some_and(|status| {
            status.status == "unknown"
                || (status.status == "failed"
                    && resource_decision.as_deref() == Some("confirmed_not_applied"))
        });
        let status = if needs_agent_resolution {
            let resource_decision = resource_decision.as_deref().unwrap_or(agent_decision);
            let issued_at = Utc::now();
            let reconciled = crate::device_agent::submit_device_resolution(
                &config,
                crate::device_agent::DeviceResolutionRequest {
                    schema_version: 1,
                    resolution_id,
                    operation_id: command.operation_id,
                    tenant_id,
                    resource_id: command.resource_id,
                    device_identity: command.device_identity,
                    device_epoch: command.device_epoch,
                    actor_principal_id,
                    decision: resource_decision.to_owned(),
                    rationale: rationale.to_owned(),
                    evidence_digest: evidence_digest.clone(),
                    issued_at,
                    expires_at: issued_at + chrono::Duration::minutes(5),
                    request_signature: String::new(),
                },
            )
            .await
            .map_err(|_| {
                OperationsError::Conflict(
                    "Device Agent did not accept the reconciliation; Resource ownership remains Indeterminate",
                )
            })?;
            let expected_status = if resource_decision == "confirmed_succeeded" {
                "succeeded"
            } else {
                "failed"
            };
            if reconciled.status != expected_status {
                return Err(OperationsError::Conflict(
                    "Device Agent reconciliation returned a conflicting terminal status",
                ));
            }
            if reconciled.operation_id != command.operation_id
                || reconciled.operation_run_id != run_id
                || reconciled.step_id != command.plan_step_id
                || reconciled.tenant_id != tenant_id
                || reconciled.resource_id != command.resource_id
                || reconciled.device_epoch != command.device_epoch
                || reconciled.actor_principal_id != command.actor_principal_id
                || reconciled.ownership_generation != command.ownership_generation
                || reconciled.plan_digest != command.plan_digest
                || reconciled.intent_digest != command.intent_digest
                || reconciled.phase != command.phase
                || reconciled.compensates_operation_id != command.compensates_operation_id
                || reconciled.retries_operation_id != command.retries_operation_id
            {
                return Err(OperationsError::Conflict(
                    "Device Agent reconciliation response does not match the persisted Resource command identity and Fencing data",
                ));
            }
            Some(reconciled)
        } else {
            status
        };
        let command_status = status
            .as_ref()
            .map(|status| status.status.clone())
            .unwrap_or_else(|| "failed".to_owned());
        let result_digest = status
            .as_ref()
            .and_then(|status| status.result_digest.clone());
        let result_summary = status
            .and_then(|status| status.result_summary)
            .unwrap_or_else(|| {
                format!(
                    "Human reconciliation: {}",
                    rationale.chars().take(400).collect::<String>()
                )
            });
        let resolution_decision = if needs_agent_resolution {
            Some(if command_status == "succeeded" {
                "confirmed_succeeded".to_owned()
            } else {
                "confirmed_not_applied".to_owned()
            })
        } else if command_status == "succeeded" {
            Some("confirmed_succeeded".to_owned())
        } else {
            None
        };
        let updated = execute(
            db,
            "UPDATE operation_device_commands SET status=$3,result_digest=COALESCE(result_digest,$4), \
                result_summary=COALESCE(result_summary,$5),resolution_decision=COALESCE($7,resolution_decision), \
                updated_at=clock_timestamp() WHERE tenant_id=$1 AND run_id=$2 AND operation_id=$6",
            vec![
                tenant_id.into(),
                run_id.into(),
                command_status.into(),
                result_digest.into(),
                result_summary.into(),
                command.operation_id.into(),
                resolution_decision.into(),
            ],
        )
        .await?;
        if updated.rows_affected() != 1 {
            return Err(OperationsError::Conflict(
                "the resolved Device Agent operation no longer matches its Core command record",
            ));
        }
    }
    Ok(())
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
    reconcile_device_agent_commands(
        &tx,
        context.tenant_id,
        run_id,
        &resource_ids,
        context.principal_id,
        resolution_id,
        &input.decision,
        &input.rationale,
        &input.evidence,
    )
    .await?;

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
                    "UPDATE operation_device_commands SET status='indeterminate',result_summary=COALESCE(result_summary,'Core lease expired after external dispatch'),updated_at=clock_timestamp() \
                     WHERE tenant_id=$1 AND run_id=$2 AND status NOT IN ('succeeded','failed')",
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
            let renewal = renew_operation_lease_once(
                &db,
                tenant_id,
                plan_id,
                run_id,
                lease_owner,
                lease_generation,
                resource_count,
            )
            .await;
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

/// Renew one direct Operation Run and its complete active Resource owner set
/// atomically. Recovery may race this transaction on another Core; either
/// the complete renewal commits before Recovery rechecks the Run, or the
/// renewal rolls back and Recovery can fence the expired Run and owners.
pub(crate) async fn renew_operation_lease_once(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
    lease_owner: Uuid,
    lease_generation: i64,
    resource_count: usize,
) -> Result<bool, DbErr> {
    let tx = db.begin().await?;
    let run = execute(
        &tx,
        "UPDATE operation_runs SET lease_until=clock_timestamp()+interval '15 minutes' \
         WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running' \
           AND lease_owner=$4 AND lease_generation=$5 AND lease_until>clock_timestamp()",
        vec![
            tenant_id.into(),
            plan_id.into(),
            run_id.into(),
            lease_owner.into(),
            lease_generation.into(),
        ],
    )
    .await?;
    if run.rows_affected() != 1 {
        tx.rollback().await?;
        return Ok(false);
    }
    let ownership = execute(
        &tx,
        "UPDATE resource_execution_ownerships SET lease_expires_at=clock_timestamp()+interval '15 minutes',heartbeat_at=clock_timestamp() \
         WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3 \
           AND state='active' AND lease_expires_at>clock_timestamp()",
        vec![tenant_id.into(), plan_id.into(), run_id.into()],
    )
    .await?;
    if ownership.rows_affected() as usize != resource_count {
        tx.rollback().await?;
        return Ok(false);
    }
    tx.commit().await?;
    Ok(true)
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

#[derive(FromQueryResult)]
struct ReconciliationJobTaskBinding {
    resource_id: Uuid,
    work_plan_id: Uuid,
    task_id: Uuid,
    operation_plan_id: Uuid,
    plan_digest: String,
    preview_id: Uuid,
    preview_revision: i64,
    plan_reconciliation_revision: i64,
    desired_state_id: Uuid,
    desired_state_version: i64,
    desired_state_digest: String,
    authorization_id: Uuid,
    authorization_fingerprint: String,
    authorization_revision: DateTime<Utc>,
    interface_id: Uuid,
    interface_name: String,
    reconciliation_status: String,
    reconciliation_revision: i64,
    linked_work_plan_id: Option<Uuid>,
    linked_task_id: Option<Uuid>,
    linked_job_id: Option<Uuid>,
    task_kind: String,
    task_payload: JsonValue,
}

async fn validate_reconciliation_job_task_binding(
    tx: &impl ConnectionTrait,
    details: &PlanDetails,
    lease: &crate::jobs::JobLease,
    work_plan_id: Uuid,
    task_id: Uuid,
) -> Result<(), OperationsError> {
    let reconciliation_id = details
        .plan
        .reconciliation_id
        .ok_or(OperationsError::Conflict(
            "Reconciliation identity is missing from the MTU Plan",
        ))?;
    let binding: Option<ReconciliationJobTaskBinding> = fetch_one(
        tx,
        "SELECT binding.resource_id,binding.work_plan_id,binding.task_id,binding.operation_plan_id, \
                binding.plan_digest,binding.preview_id,binding.preview_revision,binding.plan_reconciliation_revision, \
                binding.desired_state_id,binding.desired_state_version,binding.desired_state_digest, \
                binding.authorization_id,binding.authorization_fingerprint,binding.authorization_revision, \
                binding.interface_id,binding.interface_name,reconciliation.status AS reconciliation_status, \
                reconciliation.revision AS reconciliation_revision,reconciliation.work_plan_id AS linked_work_plan_id, \
                reconciliation.work_plan_task_id AS linked_task_id,reconciliation.job_id AS linked_job_id, \
                task.task_kind,task.task_payload \
         FROM reconciliation_work_plan_task_bindings binding \
         JOIN resource_reconciliations reconciliation ON reconciliation.tenant_id=binding.tenant_id \
           AND reconciliation.id=binding.reconciliation_id \
         JOIN work_plan_tasks task ON task.tenant_id=binding.tenant_id AND task.work_plan_id=binding.work_plan_id \
           AND task.id=binding.task_id \
         WHERE binding.tenant_id=$1 AND binding.reconciliation_id=$2 AND binding.work_plan_id=$3 \
           AND binding.task_id=$4 FOR UPDATE OF binding,reconciliation,task",
        vec![lease.tenant_id.into(), reconciliation_id.into(), work_plan_id.into(), task_id.into()],
    ).await?;
    let binding = binding.ok_or(OperationsError::Conflict(
        "Reconciliation Apply requires its immutable WorkPlan Task binding",
    ))?;
    let source: ReconciliationMtuBinding =
        serde_json::from_value(details.plan.reconciliation_binding.clone().ok_or(
            OperationsError::Conflict("Operation Plan Reconciliation evidence is missing"),
        )?)
        .map_err(|_| {
            OperationsError::Conflict("Operation Plan Reconciliation evidence is invalid")
        })?;
    let payload_plan = binding
        .task_payload
        .get("operation_plan_id")
        .and_then(JsonValue::as_str);
    let payload_digest = binding
        .task_payload
        .get("plan_digest")
        .and_then(JsonValue::as_str);
    let expected_plan_id = details.plan.id.to_string();
    let valid = binding.resource_id == details.resource_ids.first().copied().unwrap_or_default()
        && binding.operation_plan_id == details.plan.id
        && binding.plan_digest == details.plan.plan_digest.as_deref().unwrap_or_default()
        && Some(binding.preview_id) == details.plan.preview_id
        && binding.preview_revision == details.plan.preview_revision
        && binding.plan_reconciliation_revision == source.reconciliation_revision
        && binding.desired_state_id == source.desired_state_id
        && binding.desired_state_version == source.desired_state_version
        && binding.desired_state_digest == source.desired_state_digest
        && binding.authorization_id == source.authorization_id
        && binding.authorization_fingerprint == source.authorization_fingerprint
        && binding.authorization_revision == source.authorization_revision
        && binding.interface_id == source.interface_id
        && binding.interface_name == source.interface_name
        && binding.work_plan_id == work_plan_id
        && binding.task_id == task_id
        && binding.reconciliation_status == "executing"
        && binding.reconciliation_revision >= binding.plan_reconciliation_revision + 2
        && binding.linked_work_plan_id == Some(work_plan_id)
        && binding.linked_task_id == Some(task_id)
        && binding.linked_job_id == Some(lease.job_id)
        && binding.task_kind
            == if source.source_path == "/network/mtu" {
                "resource.interface.mtu.set"
            } else {
                "resource.interface.address.mutate"
            }
        && payload_plan == Some(expected_plan_id.as_str())
        && payload_digest == details.plan.plan_digest.as_deref();
    if !valid {
        return Err(OperationsError::Conflict(
            "Reconciliation Task, Job, Plan, Preview, or Desired State binding changed before Apply",
        ));
    }
    Ok(())
}

/// Apply is available only after Phase 3.3-E created and explicitly enqueued
/// the exact immutable WorkPlan Task binding. Direct Apply remains deferred.
fn ensure_reconciliation_apply_deferred(
    plan: &OperationPlan,
    phase: &str,
    trusted_job_binding: bool,
) -> Result<(), OperationsError> {
    if phase == "apply" && plan.reconciliation_id.is_some() && !trusted_job_binding {
        return Err(OperationsError::Conflict(
            "Reconciliation Apply requires the explicitly enqueued, approved WorkPlan Task",
        ));
    }
    Ok(())
}

fn plan_digest(
    plan: &OperationPlan,
    resource_ids: &[Uuid],
    adapter_preview: &JsonValue,
    capabilities: &JsonValue,
    preconditions: &JsonValue,
) -> Result<String, OperationsError> {
    let mut canonical = json!({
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
    if let Some(binding) = plan.reconciliation_binding.as_ref() {
        canonical["reconciliation_id"] = json!(plan.reconciliation_id);
        canonical["requester_principal_id"] = json!(plan.requested_by_principal_id);
        canonical["reconciliation_binding"] = binding.clone();
        canonical["execution_controls"] = json!({
            "risk_level": plan.risk_level,
            "backup_supported": plan.backup_supported,
            "rollback_supported": plan.rollback_supported,
            "management_connection_risk": plan.management_connection_risk,
            "approval_required": plan.approval_required,
        });
        canonical["preview_identity"] = json!({
            "preview_id": plan.preview_id,
            "preview_revision": plan.preview_revision,
            "expires_at": plan.expires_at,
        });
    }
    let bytes = serde_json::to_vec(&canonicalize_json(canonical))
        .map_err(|_| OperationsError::Invalid("could not canonicalize the Plan"))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

/// Move a Reconciliation Preview into the expired state while preserving its
/// content digest, so integration tests exercise the DB-clock expiry guard
/// instead of stopping earlier at the stale-digest check.
#[cfg(test)]
pub(crate) async fn expire_preview_for_test(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
) -> Result<String, OperationsError> {
    let tx = db.begin().await?;
    let plan: Option<PlanRunGuard> = fetch_one(
        &tx,
        "SELECT id FROM operation_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    if plan.is_none() {
        return Err(OperationsError::NotFound);
    }
    execute(
        &tx,
        "UPDATE operation_plans SET expires_at=clock_timestamp()-interval '1 second' WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), plan_id.into()],
    )
    .await?;
    let details = get_plan(&tx, tenant_id, plan_id).await?;
    let digest = plan_digest(
        &details.plan,
        &details.resource_ids,
        &details.plan.adapter_preview,
        &details.plan.capabilities,
        &details.plan.preconditions,
    )?;
    execute(
        &tx,
        "UPDATE operation_plans SET plan_digest=$3 WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), plan_id.into(), digest.clone().into()],
    )
    .await?;
    tx.commit().await?;
    Ok(digest)
}

fn canonicalize_json(value: JsonValue) -> JsonValue {
    match value {
        JsonValue::Object(object) => {
            let sorted = object.into_iter().collect::<BTreeMap<_, _>>();
            JsonValue::Object(
                sorted
                    .into_iter()
                    .map(|(key, value)| (key, canonicalize_json(value)))
                    .collect(),
            )
        }
        JsonValue::Array(items) => {
            JsonValue::Array(items.into_iter().map(canonicalize_json).collect())
        }
        other => other,
    }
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
        CreatePlan, CreateProtection, OperationPlan,
        job_operation_phase_continues_after_cancellation, plan_digest, precondition_state_digest,
        summarize_step_results, validate_create_plan, validate_protection,
    };
    use crate::operations::adapter::AdapterStepResult;
    use chrono::{Duration, Utc};
    use serde_json::json;
    use std::collections::BTreeMap;
    use uuid::Uuid;

    #[test]
    fn cancelled_job_can_continue_verify_and_compensating_rollback_phases() {
        assert!(!job_operation_phase_continues_after_cancellation("apply"));
        assert!(job_operation_phase_continues_after_cancellation("verify"));
        assert!(job_operation_phase_continues_after_cancellation("rollback"));
    }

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
    fn bridge_runtime_countdowns_do_not_invalidate_preview_preconditions() {
        let preview = json!({
            "interfaces":[{"name":"br-test","kind":"bridge","info":{
                "vlan_filtering":0,"vlan_default_pvid":1,"gc_timer":300.0,"hello_timer":0.0
            }}],
            "bridges":[{"name":"br-test","kind":"bridge","info":{
                "vlan_filtering":0,"vlan_default_pvid":1,"gc_timer":300.0,"hello_timer":0.0
            }}]
        });
        let later = json!({
            "interfaces":[{"name":"br-test","kind":"bridge","info":{
                "vlan_filtering":0,"vlan_default_pvid":1,"gc_timer":297.0,"hello_timer":42.0
            }}],
            "bridges":[{"name":"br-test","kind":"bridge","info":{
                "vlan_filtering":0,"vlan_default_pvid":1,"gc_timer":297.0,"hello_timer":42.0
            }}]
        });
        assert_eq!(
            precondition_state_digest(&preview).unwrap(),
            precondition_state_digest(&later).unwrap(),
            "kernel bridge countdowns must not invalidate a configuration Preview"
        );

        let changed_configuration = json!({
            "interfaces":[{"name":"br-test","kind":"bridge","info":{
                "vlan_filtering":1,"vlan_default_pvid":1,"gc_timer":297.0,"hello_timer":42.0
            }}],
            "bridges":[{"name":"br-test","kind":"bridge","info":{
                "vlan_filtering":1,"vlan_default_pvid":1,"gc_timer":297.0,"hello_timer":42.0
            }}]
        });
        assert_ne!(
            precondition_state_digest(&preview).unwrap(),
            precondition_state_digest(&changed_configuration).unwrap(),
            "a real Bridge VLAN filtering change must still invalidate the Preview"
        );
    }

    #[test]
    fn reconciliation_digest_is_canonical_and_binds_source_revision_and_preview_identity() {
        let now = Utc::now();
        let resource_id = Uuid::new_v4();
        let mut plan = OperationPlan {
            id: Uuid::new_v4(),
            tenant_id: Uuid::new_v4(),
            title: "Set interface MTU".into(),
            operation: "configure-interface".into(),
            adapter_id: "linux-native".into(),
            status: "approval_required".into(),
            requested_by_principal_id: Uuid::new_v4(),
            desired_state: json!({"action":"set_mtu","interface":"eth0","mtu":1500}),
            reconciliation_id: Some(Uuid::new_v4()),
            reconciliation_binding: Some(json!({
                "reconciliation_id":Uuid::new_v4(),
                "reconciliation_revision":3,
                "desired_state_id":Uuid::new_v4(),
                "desired_state_version":8,
                "desired_state_digest":"a4d2",
                "source_drift_id":Uuid::new_v4(),
                "source_path":"/network/mtu",
                "source_desired_value":1500,
                "source_observed_value":9000,
                "source_observation_id":Uuid::new_v4(),
                "source_snapshot_id":Uuid::new_v4(),
                "source_observation_json_pointer":"/interfaces/0/mtu",
                "current_observation_id":Uuid::new_v4(),
                "current_snapshot_id":Uuid::new_v4(),
                "current_observation_json_pointer":"/interfaces/0/mtu",
                "authorization_id":Uuid::new_v4(),
                "authorization_fingerprint":"auth-fingerprint",
                "authorization_revision":now,
                "interface_id":Uuid::new_v4(),
                "interface_name":"eth0"
            })),
            adapter_authorizations: json!({resource_id.to_string():Uuid::new_v4()}),
            adapter_preview: json!({"risk_level":"normal","steps":[{"action":"configure-interface","mtu":1500}]}),
            capabilities: json!({"adapter_id":"linux-native","available":["config.validate"]}),
            validation: json!([{"passed":true,"code":"adapter_validation"}]),
            impact: json!([{"resource_id":resource_id,"mtu":1500}]),
            preconditions: json!({"authorization_target_fingerprints":{"resource":"fingerprint"}}),
            plan_digest: None,
            preview_id: Some(Uuid::new_v4()),
            preview_revision: 1,
            risk_level: "normal".into(),
            backup_supported: false,
            rollback_supported: false,
            management_connection_risk: false,
            approval_required: true,
            last_error: None,
            created_at: now,
            updated_at: now,
            expires_at: Some(now + Duration::minutes(30)),
        };
        let resources = [resource_id];
        let adapter_preview = plan.adapter_preview.clone();
        let capabilities = plan.capabilities.clone();
        let preconditions = plan.preconditions.clone();
        let digest = plan_digest(
            &plan,
            &resources,
            &adapter_preview,
            &capabilities,
            &preconditions,
        )
        .unwrap();
        assert_eq!(
            digest,
            plan_digest(
                &plan,
                &resources,
                &adapter_preview,
                &capabilities,
                &preconditions,
            )
            .unwrap(),
            "identical provenance and Preview inputs must hash deterministically"
        );

        let mut changed_version = plan.clone();
        changed_version.reconciliation_binding.as_mut().unwrap()["desired_state_version"] =
            json!(9);
        assert_eq!(changed_version.desired_state, plan.desired_state);
        assert_ne!(
            digest,
            plan_digest(
                &changed_version,
                &resources,
                &adapter_preview,
                &capabilities,
                &preconditions,
            )
            .unwrap(),
            "a new Desired State version changes the digest even when the MTU is unchanged"
        );

        let mut changed_evidence = plan.clone();
        changed_evidence.reconciliation_binding.as_mut().unwrap()["current_snapshot_id"] =
            json!(Uuid::new_v4());
        assert_ne!(
            digest,
            plan_digest(
                &changed_evidence,
                &resources,
                &adapter_preview,
                &capabilities,
                &preconditions,
            )
            .unwrap()
        );

        let mut changed_authorization = plan.clone();
        changed_authorization
            .reconciliation_binding
            .as_mut()
            .unwrap()["authorization_fingerprint"] =
            json!("new-authorization-permission-fingerprint");
        assert_ne!(
            digest,
            plan_digest(
                &changed_authorization,
                &resources,
                &adapter_preview,
                &capabilities,
                &preconditions,
            )
            .unwrap(),
            "an Authorization permission or target fingerprint change alters the Digest"
        );

        let mut changed_authorization_revision = plan.clone();
        changed_authorization_revision
            .reconciliation_binding
            .as_mut()
            .unwrap()["authorization_revision"] = json!(now + Duration::seconds(1));
        assert_ne!(
            digest,
            plan_digest(
                &changed_authorization_revision,
                &resources,
                &adapter_preview,
                &capabilities,
                &preconditions,
            )
            .unwrap(),
            "an Authorization revision change alters the Digest"
        );

        let mut changed_reconciliation_revision = plan.clone();
        changed_reconciliation_revision
            .reconciliation_binding
            .as_mut()
            .unwrap()["reconciliation_revision"] = json!(4);
        assert_ne!(
            digest,
            plan_digest(
                &changed_reconciliation_revision,
                &resources,
                &adapter_preview,
                &capabilities,
                &preconditions,
            )
            .unwrap(),
            "a newer Reconciliation revision alters the Digest"
        );

        let mut changed_preview_expiry = plan.clone();
        changed_preview_expiry.expires_at = Some(now + Duration::minutes(29));
        assert_ne!(
            digest,
            plan_digest(
                &changed_preview_expiry,
                &resources,
                &adapter_preview,
                &capabilities,
                &preconditions,
            )
            .unwrap(),
            "Preview expiry is part of the Reconciliation Digest"
        );

        let mut refreshed = plan.clone();
        refreshed.preview_id = Some(Uuid::new_v4());
        refreshed.preview_revision += 1;
        assert_ne!(
            digest,
            plan_digest(
                &refreshed,
                &resources,
                &adapter_preview,
                &capabilities,
                &preconditions,
            )
            .unwrap(),
            "a refreshed Preview identity cannot reuse the previous digest"
        );

        let mut approval_optional = plan.clone();
        approval_optional.approval_required = false;
        assert_ne!(
            digest,
            plan_digest(
                &approval_optional,
                &resources,
                &adapter_preview,
                &capabilities,
                &preconditions,
            )
            .unwrap(),
            "the Approval requirement is part of the Reconciliation Plan Digest"
        );

        let mut changed_rollback = plan.clone();
        changed_rollback.rollback_supported = true;
        assert_ne!(
            digest,
            plan_digest(
                &changed_rollback,
                &resources,
                &adapter_preview,
                &capabilities,
                &preconditions,
            )
            .unwrap(),
            "the Rollback capability is part of the Reconciliation Plan Digest"
        );

        let mut changed_management_risk = plan.clone();
        changed_management_risk.management_connection_risk = true;
        assert_ne!(
            digest,
            plan_digest(
                &changed_management_risk,
                &resources,
                &adapter_preview,
                &capabilities,
                &preconditions,
            )
            .unwrap(),
            "management connection risk is part of the Reconciliation Plan Digest"
        );

        plan.reconciliation_id = None;
        plan.reconciliation_binding = None;
        let legacy_digest = plan_digest(
            &plan,
            &resources,
            &adapter_preview,
            &capabilities,
            &preconditions,
        )
        .unwrap();
        plan.preview_id = Some(Uuid::new_v4());
        plan.preview_revision = 99;
        plan.expires_at = Some(now + Duration::hours(2));
        assert_eq!(
            legacy_digest,
            plan_digest(
                &plan,
                &resources,
                &adapter_preview,
                &capabilities,
                &preconditions,
            )
            .unwrap(),
            "legacy non-Reconciliation Plan digests retain their prior field contract"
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
