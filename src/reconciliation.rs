//! Durable, tenant-scoped Desired State reconciliation domain model.
//!
//! This module intentionally stops at the domain boundary. It does not create
//! Operation Plans, WorkPlans, Tasks or Jobs and it never performs an Apply.

use std::{collections::BTreeMap, fmt};

use chrono::Utc;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbErr,
    EntityTrait, QueryFilter, QueryOrder, QuerySelect, Set, Statement, TransactionTrait,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::entities::{
    device_observation, device_plan_request, device_snapshot, discovery_authorization,
    drift_candidate, reconciliation_state_transition, resource_desired_state,
    resource_reconciliation,
};

const ACTIVE_STATES: &[&str] = &[
    "pending",
    "processing",
    "plan_ready",
    "awaiting_approval",
    "ready_to_execute",
    "executing",
    "verification_pending",
    "indeterminate",
];

/// Source evidence must be recent enough for a human-requested reconciliation.
/// Phase 3.3-A names this policy; later stages may trigger a fresh authorized
/// Discovery run when the captured Observation falls outside this window.
const SOURCE_OBSERVATION_MAX_AGE_SECONDS: i64 = 5 * 60;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconciliationState {
    Pending,
    Processing,
    PlanReady,
    AwaitingApproval,
    ReadyToExecute,
    Executing,
    VerificationPending,
    Converged,
    Conflict,
    Unsupported,
    Failed,
    Indeterminate,
    Superseded,
    Cancelled,
}

impl ReconciliationState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Processing => "processing",
            Self::PlanReady => "plan_ready",
            Self::AwaitingApproval => "awaiting_approval",
            Self::ReadyToExecute => "ready_to_execute",
            Self::Executing => "executing",
            Self::VerificationPending => "verification_pending",
            Self::Converged => "converged",
            Self::Conflict => "conflict",
            Self::Unsupported => "unsupported",
            Self::Failed => "failed",
            Self::Indeterminate => "indeterminate",
            Self::Superseded => "superseded",
            Self::Cancelled => "cancelled",
        }
    }

    fn allows_from(self, old: Self) -> bool {
        use ReconciliationState as S;
        match old {
            S::Pending => matches!(
                self,
                S::Processing
                    | S::Conflict
                    | S::Unsupported
                    | S::Failed
                    | S::Superseded
                    | S::Cancelled
            ),
            S::Processing => matches!(
                self,
                S::PlanReady
                    | S::Conflict
                    | S::Unsupported
                    | S::Failed
                    | S::Superseded
                    | S::Cancelled
            ),
            S::PlanReady => matches!(
                self,
                S::AwaitingApproval
                    | S::ReadyToExecute
                    | S::Conflict
                    | S::Unsupported
                    | S::Failed
                    | S::Superseded
                    | S::Cancelled
            ),
            S::AwaitingApproval => matches!(
                self,
                S::ReadyToExecute | S::Conflict | S::Failed | S::Superseded | S::Cancelled
            ),
            S::ReadyToExecute => matches!(
                self,
                S::Executing | S::Conflict | S::Failed | S::Superseded | S::Cancelled
            ),
            S::Executing => matches!(
                self,
                S::VerificationPending
                    | S::Conflict
                    | S::Failed
                    | S::Indeterminate
                    | S::Superseded
                    | S::Cancelled
            ),
            S::VerificationPending => matches!(
                self,
                S::Converged | S::Conflict | S::Failed | S::Indeterminate | S::Superseded
            ),
            S::Indeterminate => {
                matches!(
                    self,
                    S::Executing | S::VerificationPending | S::Failed | S::Conflict | S::Superseded
                )
            }
            S::Converged
            | S::Conflict
            | S::Unsupported
            | S::Failed
            | S::Superseded
            | S::Cancelled => false,
        }
    }
}

impl TryFrom<&str> for ReconciliationState {
    type Error = ReconciliationError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "pending" => Ok(Self::Pending),
            "processing" => Ok(Self::Processing),
            "plan_ready" => Ok(Self::PlanReady),
            "awaiting_approval" => Ok(Self::AwaitingApproval),
            "ready_to_execute" => Ok(Self::ReadyToExecute),
            "executing" => Ok(Self::Executing),
            "verification_pending" => Ok(Self::VerificationPending),
            "converged" => Ok(Self::Converged),
            "conflict" => Ok(Self::Conflict),
            "unsupported" => Ok(Self::Unsupported),
            "failed" => Ok(Self::Failed),
            "indeterminate" => Ok(Self::Indeterminate),
            "superseded" => Ok(Self::Superseded),
            "cancelled" => Ok(Self::Cancelled),
            _ => Err(ReconciliationError::Invalid(format!(
                "unknown Reconciliation state: {value}"
            ))),
        }
    }
}

#[derive(Debug)]
pub enum ReconciliationError {
    Invalid(String),
    NotFound,
    Conflict(String),
    Unsupported(String),
    StaleRevision,
    AlreadyActive,
    Database(DbErr),
}

impl fmt::Display for ReconciliationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) | Self::Conflict(message) | Self::Unsupported(message) => {
                formatter.write_str(message)
            }
            Self::NotFound => formatter.write_str("Reconciliation source was not found"),
            Self::StaleRevision => formatter.write_str("Reconciliation state revision is stale"),
            Self::AlreadyActive => {
                formatter.write_str("Resource already has an active Reconciliation")
            }
            Self::Database(_) => formatter.write_str("Reconciliation database operation failed"),
        }
    }
}

impl std::error::Error for ReconciliationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(error) => Some(error),
            _ => None,
        }
    }
}

impl From<DbErr> for ReconciliationError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

#[derive(Debug, Deserialize)]
struct RequestSource {
    drift_candidate_id: Uuid,
    resource_id: Uuid,
    observation_id: Uuid,
    snapshot_id: Uuid,
    path: String,
    desired_value: Option<Value>,
    observed_value: Option<Value>,
    requested_by_principal_id: Uuid,
    desired_state_id: Uuid,
    desired_state_version: i64,
    desired_state_digest: String,
    discovery_authorization_id: Uuid,
    authorization_fingerprint: String,
}

#[derive(Serialize)]
struct AuthorizationEvidence<'a> {
    id: Uuid,
    source_id: Uuid,
    resource_id: Uuid,
    adapter_id: &'a str,
    protocols: &'a Value,
    capabilities: &'a Value,
    target: &'a Value,
    credential_id: Option<Uuid>,
    read_allowed: bool,
    config_change_allowed: bool,
    enabled: bool,
}

#[derive(Clone, Debug, Default)]
pub struct ReconciliationLinks {
    pub plan: Option<(Uuid, Option<String>)>,
    pub work_plan_id: Option<Uuid>,
    pub work_plan_task_id: Option<Uuid>,
    pub job_id: Option<Uuid>,
}

#[derive(Clone, Debug)]
pub struct ReconciliationTransitionCommand {
    pub tenant_id: Uuid,
    pub reconciliation_id: Uuid,
    pub expected_state: ReconciliationState,
    pub expected_revision: i64,
    pub next_state: ReconciliationState,
    pub actor_principal_id: Uuid,
    pub metadata: Value,
    pub links: ReconciliationLinks,
}

/// Create one immutable Reconciliation from an already accepted Drift plan request.
/// Repeated calls for the same request return the original row. No execution work
/// is created here.
pub async fn create_from_device_plan_request(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    request_id: Uuid,
) -> Result<resource_reconciliation::Model, ReconciliationError> {
    let transaction = db.begin().await?;
    let request = device_plan_request::Entity::find_by_id(request_id)
        .filter(device_plan_request::Column::TenantId.eq(tenant_id))
        .lock_exclusive()
        .one(&transaction)
        .await?
        .ok_or(ReconciliationError::NotFound)?;

    let model = create_from_device_plan_request_in(&transaction, tenant_id, &request).await?;
    transaction.commit().await?;
    Ok(model)
}

/// Create a Reconciliation inside the caller's transaction. The request row
/// must already be locked by the caller; the fenced intake Worker uses this
/// helper so request completion and Reconciliation creation commit atomically.
pub(crate) async fn create_from_device_plan_request_in(
    transaction: &DatabaseTransaction,
    tenant_id: Uuid,
    request: &device_plan_request::Model,
) -> Result<resource_reconciliation::Model, ReconciliationError> {
    if let Some(existing) = resource_reconciliation::Entity::find()
        .filter(resource_reconciliation::Column::TenantId.eq(tenant_id))
        .filter(resource_reconciliation::Column::DevicePlanRequestId.eq(request.id))
        .one(transaction)
        .await?
    {
        return Ok(existing);
    }

    if request.status != "pending" && request.status != "claimed" {
        return Err(ReconciliationError::Conflict(
            "Device Plan Request is no longer pending".into(),
        ));
    }
    let source: RequestSource =
        serde_json::from_value(request.request_payload.clone()).map_err(|_| {
            ReconciliationError::Invalid("Device Plan Request source evidence is incomplete".into())
        })?;
    if source.resource_id != request.resource_id
        || source.drift_candidate_id != request.drift_candidate_id
        || source.requested_by_principal_id != request.requested_by_principal_id
        || source.path.trim().is_empty()
        || source.desired_state_version <= 0
    {
        return Err(ReconciliationError::Invalid(
            "Device Plan Request identity does not match its captured source".into(),
        ));
    }
    let is_mtu_path = source.path == "/network/mtu";
    let is_address_path =
        crate::interface_address::cidr_from_desired_state_path(&source.path).is_some();
    if !is_mtu_path && !is_address_path {
        return Err(ReconciliationError::Unsupported(
            "Drift source path is outside the supported interface MTU and address contract".into(),
        ));
    }
    let values_valid = if is_mtu_path {
        source.desired_value.as_ref().is_some_and(Value::is_number)
            && source.observed_value.as_ref().is_some_and(Value::is_number)
    } else {
        source
            .desired_value
            .as_ref()
            .and_then(crate::interface_address::AddressDesiredState::from_value)
            .is_some()
            && source
                .observed_value
                .as_ref()
                .and_then(crate::interface_address::AddressObservedState::from_value)
                .is_some()
    };
    if !values_valid {
        return Err(ReconciliationError::Unsupported(
            "interface Drift evidence must contain a supported MTU or address state value".into(),
        ));
    }

    let drift = drift_candidate::Entity::find_by_id(source.drift_candidate_id)
        .filter(drift_candidate::Column::TenantId.eq(tenant_id))
        .filter(drift_candidate::Column::ResourceId.eq(request.resource_id))
        .lock_exclusive()
        .one(transaction)
        .await?
        .ok_or(ReconciliationError::NotFound)?;
    if drift.status != "plan_requested"
        || drift.observation_id != source.observation_id
        || drift.snapshot_id != source.snapshot_id
        || drift.path != source.path
        || drift.desired_value != source.desired_value
        || drift.observed_value != source.observed_value
    {
        return Err(ReconciliationError::Conflict(
            "Drift source evidence has changed since the request was submitted".into(),
        ));
    }

    let observation = device_observation::Entity::find_by_id(source.observation_id)
        .filter(device_observation::Column::TenantId.eq(tenant_id))
        .filter(device_observation::Column::ResourceId.eq(request.resource_id))
        .one(transaction)
        .await?
        .ok_or(ReconciliationError::NotFound)?;
    if !observation.success || observation.authorization_id != source.discovery_authorization_id {
        return Err(ReconciliationError::Conflict(
            "Captured Observation is not a successful result of the requested Authorization".into(),
        ));
    }
    let latest_observation = device_observation::Entity::find()
        .filter(device_observation::Column::TenantId.eq(tenant_id))
        .filter(device_observation::Column::ResourceId.eq(request.resource_id))
        .filter(device_observation::Column::Success.eq(true))
        .order_by_desc(device_observation::Column::ObservedAt)
        .order_by_desc(device_observation::Column::ReceivedAt)
        .order_by_desc(device_observation::Column::Id)
        .one(transaction)
        .await?
        .ok_or(ReconciliationError::NotFound)?;
    if latest_observation.id != observation.id {
        return Err(ReconciliationError::Conflict(
            "A newer successful Observation has superseded the captured source evidence".into(),
        ));
    }
    let freshness_row = transaction
        .query_one_raw(Statement::from_sql_and_values(
            sea_orm::DatabaseBackend::Postgres,
            "SELECT ($1::timestamptz <= clock_timestamp() AND $1::timestamptz >= clock_timestamp() - make_interval(secs => $2::double precision)) AS fresh",
            vec![
                observation.observed_at.into(),
                (SOURCE_OBSERVATION_MAX_AGE_SECONDS as f64).into(),
            ],
        ))
        .await?;
    let is_fresh = freshness_row
        .ok_or_else(|| DbErr::Custom("Observation freshness query returned no row".into()))?
        .try_get_by::<bool, _>("fresh")?;
    if !is_fresh {
        return Err(ReconciliationError::Conflict(format!(
            "Source Observation is outside the {}-second freshness window",
            SOURCE_OBSERVATION_MAX_AGE_SECONDS
        )));
    }

    let snapshot = device_snapshot::Entity::find_by_id(source.snapshot_id)
        .filter(device_snapshot::Column::TenantId.eq(tenant_id))
        .filter(device_snapshot::Column::ResourceId.eq(request.resource_id))
        .one(transaction)
        .await?
        .ok_or(ReconciliationError::NotFound)?;
    if snapshot.observation_id != observation.id {
        return Err(ReconciliationError::Conflict(
            "Captured Snapshot does not belong to the source Observation".into(),
        ));
    }
    if snapshot.normalized_data != observation.normalized_data {
        return Err(ReconciliationError::Conflict(
            "Captured Snapshot content does not match its immutable Observation".into(),
        ));
    }

    let desired = resource_desired_state::Entity::find_by_id(source.desired_state_id)
        .filter(resource_desired_state::Column::TenantId.eq(tenant_id))
        .filter(resource_desired_state::Column::ResourceId.eq(request.resource_id))
        .lock_exclusive()
        .one(transaction)
        .await?
        .ok_or(ReconciliationError::NotFound)?;
    let desired_state_digest = digest_json(&desired.state)?;
    if desired.version != source.desired_state_version
        || desired_state_digest != source.desired_state_digest
    {
        return Err(ReconciliationError::Conflict(
            "Desired State changed after the Drift plan request was created".into(),
        ));
    }
    if desired.state.pointer(&source.path) != source.desired_value.as_ref()
        || observation.normalized_data.pointer(&source.path) != source.observed_value.as_ref()
        || snapshot.normalized_data.pointer(&source.path) != source.observed_value.as_ref()
    {
        return Err(ReconciliationError::Conflict(
            "Captured Drift values do not match the Desired State and immutable Observation snapshots".into(),
        ));
    }

    let authorization =
        discovery_authorization::Entity::find_by_id(source.discovery_authorization_id)
            .filter(discovery_authorization::Column::TenantId.eq(tenant_id))
            .filter(discovery_authorization::Column::ResourceId.eq(request.resource_id))
            .lock_exclusive()
            .one(transaction)
            .await?
            .ok_or(ReconciliationError::NotFound)?;
    if !authorization.enabled || !authorization.read_allowed || !authorization.config_change_allowed
    {
        return Err(ReconciliationError::Conflict(
            "Discovery Authorization is disabled or no longer permits the required read and configuration change".into(),
        ));
    }
    let current_authorization_fingerprint = authorization_fingerprint(&authorization)?;
    if current_authorization_fingerprint != source.authorization_fingerprint {
        return Err(ReconciliationError::Conflict(
            "Discovery Authorization changed after the Drift plan request was created".into(),
        ));
    }

    if resource_reconciliation::Entity::find()
        .filter(resource_reconciliation::Column::TenantId.eq(tenant_id))
        .filter(resource_reconciliation::Column::ResourceId.eq(request.resource_id))
        .filter(resource_reconciliation::Column::Status.is_in(ACTIVE_STATES.to_vec()))
        .one(transaction)
        .await?
        .is_some()
    {
        return Err(ReconciliationError::AlreadyActive);
    }

    let stored_fingerprint = request.request_fingerprint.as_deref().ok_or_else(|| {
        ReconciliationError::Invalid(
            "Device Plan Request is missing its stable source fingerprint".into(),
        )
    })?;
    let calculated_fingerprint = request_fingerprint(tenant_id, &request.request_payload)?;
    if stored_fingerprint.trim() != calculated_fingerprint {
        return Err(ReconciliationError::Invalid(
            "Device Plan Request fingerprint does not match its immutable source payload".into(),
        ));
    }

    let desired_value = source.desired_value.unwrap_or(Value::Null);
    let observed_value = source.observed_value.unwrap_or(Value::Null);
    // The Reconciliation stores the exact stable intake fingerprint. Keeping
    // the value identical lets the Worker distinguish a true duplicate from
    // a different request for the same Resource without guessing from Resource
    // identity or mutable/current source state.
    let request_fingerprint = stored_fingerprint.to_owned();

    let now = Utc::now();
    let model = resource_reconciliation::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant_id),
        resource_id: Set(request.resource_id),
        device_plan_request_id: Set(request.id),
        drift_candidate_id: Set(drift.id),
        source_observation_id: Set(observation.id),
        source_snapshot_id: Set(snapshot.id),
        desired_state_id: Set(desired.id),
        desired_state_version: Set(desired.version),
        desired_state_digest: Set(desired_state_digest),
        desired_state_snapshot: Set(canonicalize_json(desired.state)),
        source_path: Set(drift.path),
        desired_value: Set(desired_value),
        observed_value: Set(observed_value),
        discovery_authorization_id: Set(authorization.id),
        discovery_adapter_id: Set(authorization.adapter_id),
        authorization_fingerprint: Set(current_authorization_fingerprint),
        requested_by_principal_id: Set(request.requested_by_principal_id),
        source_request_payload: Set(request.request_payload.clone()),
        request_fingerprint: Set(request_fingerprint),
        status: Set(ReconciliationState::Pending.as_str().into()),
        revision: Set(1),
        plan_id: Set(None),
        plan_digest: Set(None),
        work_plan_id: Set(None),
        work_plan_task_id: Set(None),
        job_id: Set(None),
        last_transition_principal_id: Set(request.requested_by_principal_id),
        transition_metadata: Set(json!({"source": "device_plan_request"})),
        created_at: Set(now),
        updated_at: Set(now),
    }
    .insert(transaction)
    .await?;

    Ok(model)
}

pub async fn get(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    reconciliation_id: Uuid,
) -> Result<resource_reconciliation::Model, ReconciliationError> {
    resource_reconciliation::Entity::find_by_id(reconciliation_id)
        .filter(resource_reconciliation::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
        .ok_or(ReconciliationError::NotFound)
}

pub async fn history(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    reconciliation_id: Uuid,
) -> Result<Vec<reconciliation_state_transition::Model>, ReconciliationError> {
    // Resolve the parent first so a missing or cross-Tenant ID is not confused
    // with an empty history.
    get(db, tenant_id, reconciliation_id).await?;
    Ok(reconciliation_state_transition::Entity::find()
        .filter(reconciliation_state_transition::Column::TenantId.eq(tenant_id))
        .filter(reconciliation_state_transition::Column::ReconciliationId.eq(reconciliation_id))
        .order_by_asc(reconciliation_state_transition::Column::Revision)
        .all(db)
        .await?)
}

/// Compare-and-swap a state transition under a row lock. The database trigger
/// writes append-only history, Audit and Outbox records in this same transaction.
pub async fn transition(
    db: &DatabaseConnection,
    command: ReconciliationTransitionCommand,
) -> Result<resource_reconciliation::Model, ReconciliationError> {
    let transaction = db.begin().await?;
    let updated = transition_in(&transaction, command).await?;
    transaction.commit().await?;
    Ok(updated)
}

/// Apply a compare-and-swap transition inside a caller-owned transaction.
/// This lets Plan creation, Reconciliation linkage, history, Audit and Outbox
/// records commit as one unit.
pub(crate) async fn transition_in(
    transaction: &DatabaseTransaction,
    command: ReconciliationTransitionCommand,
) -> Result<resource_reconciliation::Model, ReconciliationError> {
    let ReconciliationTransitionCommand {
        tenant_id,
        reconciliation_id,
        expected_state,
        expected_revision,
        next_state,
        actor_principal_id,
        metadata,
        links,
    } = command;
    if !metadata.is_object() {
        return Err(ReconciliationError::Invalid(
            "Reconciliation transition metadata must be a JSON object".into(),
        ));
    }
    if !next_state.allows_from(expected_state) {
        return Err(ReconciliationError::Invalid(format!(
            "invalid Reconciliation transition from {} to {}",
            expected_state.as_str(),
            next_state.as_str()
        )));
    }
    let next_revision = expected_revision
        .checked_add(1)
        .ok_or_else(|| ReconciliationError::Invalid("Reconciliation revision overflow".into()))?;

    let current = resource_reconciliation::Entity::find_by_id(reconciliation_id)
        .filter(resource_reconciliation::Column::TenantId.eq(tenant_id))
        .lock_exclusive()
        .one(transaction)
        .await?
        .ok_or(ReconciliationError::NotFound)?;
    if current.revision != expected_revision || current.status != expected_state.as_str() {
        return Err(ReconciliationError::StaleRevision);
    }

    let mut active: resource_reconciliation::ActiveModel = current.into();
    active.status = Set(next_state.as_str().into());
    active.revision = Set(next_revision);
    active.last_transition_principal_id = Set(actor_principal_id);
    active.transition_metadata = Set(canonicalize_json(metadata));
    active.updated_at = Set(Utc::now());
    if let Some((plan_id, plan_digest)) = links.plan {
        active.plan_id = Set(Some(plan_id));
        active.plan_digest = Set(plan_digest);
    }
    if let Some(work_plan_id) = links.work_plan_id {
        active.work_plan_id = Set(Some(work_plan_id));
    }
    if let Some(work_plan_task_id) = links.work_plan_task_id {
        active.work_plan_task_id = Set(Some(work_plan_task_id));
    }
    if let Some(job_id) = links.job_id {
        active.job_id = Set(Some(job_id));
    }

    Ok(active.update(transaction).await?)
}

/// Stable idempotency fingerprint for one immutable Drift / Desired State /
/// Authorization evidence tuple. The requester is deliberately excluded so
/// repeat clicks by different authorized Principals still identify one
/// logical request; the first request's requester remains the audit actor.
pub fn request_fingerprint(
    tenant_id: Uuid,
    request_payload: &Value,
) -> Result<String, ReconciliationError> {
    let source: RequestSource = serde_json::from_value(request_payload.clone()).map_err(|_| {
        ReconciliationError::Invalid("Device Plan Request source evidence is incomplete".into())
    })?;
    digest_json(&json!({
        "tenant_id": tenant_id,
        "resource_id": source.resource_id,
        "drift_candidate_id": source.drift_candidate_id,
        "observation_id": source.observation_id,
        "snapshot_id": source.snapshot_id,
        "path": source.path,
        "desired_value": source.desired_value,
        "observed_value": source.observed_value,
        "desired_state_id": source.desired_state_id,
        "desired_state_version": source.desired_state_version,
        "desired_state_digest": source.desired_state_digest,
        "discovery_authorization_id": source.discovery_authorization_id,
        "authorization_fingerprint": source.authorization_fingerprint,
    }))
}

pub fn digest_json(value: &Value) -> Result<String, ReconciliationError> {
    digest_serializable(&canonicalize_json(value.clone()))
}

pub fn authorization_fingerprint(
    authorization: &discovery_authorization::Model,
) -> Result<String, ReconciliationError> {
    digest_serializable(&AuthorizationEvidence {
        id: authorization.id,
        source_id: authorization.source_id,
        resource_id: authorization.resource_id,
        adapter_id: &authorization.adapter_id,
        protocols: &authorization.protocols,
        capabilities: &authorization.capabilities,
        target: &authorization.target,
        credential_id: authorization.credential_id,
        read_allowed: authorization.read_allowed,
        config_change_allowed: authorization.config_change_allowed,
        enabled: authorization.enabled,
    })
}

fn digest_serializable(value: &impl Serialize) -> Result<String, ReconciliationError> {
    let bytes = serde_json::to_vec(value).map_err(|_| {
        ReconciliationError::Invalid("Unable to serialize reconciliation evidence".into())
    })?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn canonicalize_json(value: Value) -> Value {
    match value {
        Value::Object(object) => {
            let sorted = object.into_iter().collect::<BTreeMap<_, _>>();
            Value::Object(
                sorted
                    .into_iter()
                    .map(|(key, value)| (key, canonicalize_json(value)))
                    .collect::<Map<_, _>>(),
            )
        }
        Value::Array(items) => Value::Array(items.into_iter().map(canonicalize_json).collect()),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ReconciliationState as S, authorization_fingerprint, canonicalize_json, digest_json,
    };
    use chrono::Utc;
    use serde_json::json;
    use uuid::Uuid;

    use crate::entities::discovery_authorization;

    #[test]
    fn state_machine_allows_only_explicit_forward_transitions() {
        assert!(S::Processing.allows_from(S::Pending));
        assert!(S::AwaitingApproval.allows_from(S::PlanReady));
        assert!(S::Indeterminate.allows_from(S::Executing));
        assert!(S::VerificationPending.allows_from(S::Indeterminate));
        assert!(S::Converged.allows_from(S::VerificationPending));
        assert!(!S::Converged.allows_from(S::Executing));
        assert!(S::Executing.allows_from(S::Indeterminate));
        assert!(!S::Executing.allows_from(S::Pending));
        assert!(!S::Converged.allows_from(S::Indeterminate));
        assert!(!S::Pending.allows_from(S::Converged));
    }

    #[test]
    fn canonical_digest_ignores_object_key_insertion_order_but_not_values() {
        let first = json!({"network":{"mtu":1500,"enabled":true},"name":"edge"});
        let second = json!({"name":"edge","network":{"enabled":true,"mtu":1500}});
        assert_eq!(digest_json(&first).unwrap(), digest_json(&second).unwrap());
        assert_ne!(
            digest_json(&first).unwrap(),
            digest_json(&json!({"name":"edge","network":{"mtu":9000,"enabled":true}})).unwrap()
        );
        assert_eq!(canonicalize_json(first.clone()), canonicalize_json(second));
    }

    #[test]
    fn authorization_fingerprint_covers_mutation_permission_and_target() {
        let now = Utc::now();
        let base = discovery_authorization::Model {
            id: Uuid::new_v4(),
            tenant_id: Uuid::new_v4(),
            source_id: Uuid::new_v4(),
            resource_id: Uuid::new_v4(),
            adapter_id: "linux-native".into(),
            protocols: json!(["ssh"]),
            capabilities: json!(["network.read", "network.mtu.write"]),
            target: json!({"host":"192.0.2.10"}),
            credential_id: None,
            poll_interval_seconds: 300,
            read_allowed: true,
            config_change_allowed: true,
            enabled: true,
            next_run_at: now,
            consecutive_failures: 0,
            last_error_code: None,
            last_error_message: None,
            lease_until: None,
            lease_owner: None,
            created_by_principal_id: Uuid::new_v4(),
            created_at: now,
            updated_at: now,
        };
        let base_fingerprint = authorization_fingerprint(&base).unwrap();

        let mut permission_changed = base.clone();
        permission_changed.config_change_allowed = false;
        assert_ne!(
            base_fingerprint,
            authorization_fingerprint(&permission_changed).unwrap()
        );

        let mut target_changed = base.clone();
        target_changed.target = json!({"host":"192.0.2.11"});
        assert_ne!(
            base_fingerprint,
            authorization_fingerprint(&target_changed).unwrap()
        );

        let mut scheduling_changed = base.clone();
        scheduling_changed.next_run_at = now + chrono::Duration::minutes(5);
        assert_eq!(
            base_fingerprint,
            authorization_fingerprint(&scheduling_changed).unwrap(),
            "scheduler lease state is not authorization evidence"
        );
    }
}
