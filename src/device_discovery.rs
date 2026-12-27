//! Authorized device discovery, immutable observations, snapshots and drift.
//!
//! This module owns the reconciliation boundary. Discovery writes observations
//! and snapshots only; Resource identity and Desired State change only through
//! explicit user actions.

use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
    sync::Arc,
    time::Duration,
};

use chrono::{DateTime, Utc};
use sea_orm::sea_query::Expr;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, ConnectionTrait, DatabaseBackend, DatabaseConnection,
    DatabaseTransaction, DbErr, EntityTrait, FromQueryResult, QueryFilter, QueryOrder, QuerySelect,
    Set, Statement, TransactionTrait,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::{
    adapters::{AdapterError, AdapterRegistry, AdapterRequest, CapabilitySet},
    entities::{
        device_config_backup, device_credential, device_observation, device_plan_request,
        device_snapshot, discovery_authorization, discovery_source, drift_candidate, resource,
        resource_desired_state,
    },
    vault::CredentialVault,
};

const MAX_STATE_BYTES: usize = 512 * 1024;
const MAX_LIST_LIMIT: u64 = 200;
const MIN_POLL_INTERVAL_SECONDS: i32 = 300;
const MAX_POLL_INTERVAL_SECONDS: i32 = 86_400;

#[derive(Debug)]
pub enum DeviceDiscoveryError {
    Invalid(String),
    NotFound,
    Disabled,
    AlreadyRunning,
    NotAuthorized,
    VaultUnavailable,
    Adapter(AdapterError),
    Database(DbErr),
}

impl From<DbErr> for DeviceDiscoveryError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

impl From<AdapterError> for DeviceDiscoveryError {
    fn from(error: AdapterError) -> Self {
        Self::Adapter(error)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateDiscoveryAuthorization {
    pub source_id: Uuid,
    pub resource_id: Uuid,
    pub protocols: Vec<String>,
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub target: Option<Value>,
    pub credential_id: Option<Uuid>,
    pub poll_interval_seconds: Option<i32>,
    pub read_allowed: Option<bool>,
    pub config_change_allowed: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateDiscoveryAuthorization {
    pub enabled: Option<bool>,
    pub read_allowed: Option<bool>,
    pub config_change_allowed: Option<bool>,
    pub poll_interval_seconds: Option<i32>,
    pub target: Option<Value>,
}

#[derive(Debug, Serialize)]
pub struct DiscoveryAuthorization {
    pub id: Uuid,
    pub source_id: Uuid,
    pub resource_id: Uuid,
    pub adapter_id: String,
    pub protocols: Vec<String>,
    pub capabilities: Vec<String>,
    pub target: Value,
    pub credential_id: Option<Uuid>,
    pub poll_interval_seconds: i32,
    pub read_allowed: bool,
    pub config_change_allowed: bool,
    pub enabled: bool,
    pub next_run_at: DateTime<Utc>,
    pub consecutive_failures: i32,
    pub last_error_code: Option<String>,
    pub last_error_message: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<discovery_authorization::Model> for DiscoveryAuthorization {
    fn from(model: discovery_authorization::Model) -> Self {
        Self {
            id: model.id,
            source_id: model.source_id,
            resource_id: model.resource_id,
            adapter_id: model.adapter_id,
            protocols: model
                .protocols
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect(),
            capabilities: model
                .capabilities
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect(),
            target: model.target,
            credential_id: model.credential_id,
            poll_interval_seconds: model.poll_interval_seconds,
            read_allowed: model.read_allowed,
            config_change_allowed: model.config_change_allowed,
            enabled: model.enabled,
            next_run_at: model.next_run_at,
            consecutive_failures: model.consecutive_failures,
            last_error_code: model.last_error_code,
            last_error_message: model.last_error_message,
            created_at: model.created_at,
            updated_at: model.updated_at,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct CredentialSummary {
    pub id: Uuid,
    pub credential_type: String,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct DeviceObservation {
    pub id: Uuid,
    pub authorization_id: Uuid,
    pub resource_id: Uuid,
    pub adapter_id: String,
    pub protocol: String,
    pub observed_at: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
    pub success: bool,
    pub normalized_data: Value,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
}

impl From<device_observation::Model> for DeviceObservation {
    fn from(model: device_observation::Model) -> Self {
        Self {
            id: model.id,
            authorization_id: model.authorization_id,
            resource_id: model.resource_id,
            adapter_id: model.adapter_id,
            protocol: model.protocol,
            observed_at: model.observed_at,
            received_at: model.received_at,
            success: model.success,
            normalized_data: model.normalized_data,
            error_code: model.error_code,
            error_message: model.error_message,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct DeviceSnapshot {
    pub id: Uuid,
    pub resource_id: Uuid,
    pub observation_id: Uuid,
    pub normalized_data: Value,
    pub created_at: DateTime<Utc>,
}

impl From<device_snapshot::Model> for DeviceSnapshot {
    fn from(model: device_snapshot::Model) -> Self {
        Self {
            id: model.id,
            resource_id: model.resource_id,
            observation_id: model.observation_id,
            normalized_data: model.normalized_data,
            created_at: model.created_at,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct DriftCandidate {
    pub id: Uuid,
    pub resource_id: Uuid,
    pub observation_id: Uuid,
    pub snapshot_id: Uuid,
    pub path: String,
    pub desired_value: Option<Value>,
    pub observed_value: Option<Value>,
    pub status: String,
    pub first_seen_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub decision_by_principal_id: Option<Uuid>,
    pub decided_at: Option<DateTime<Utc>>,
    pub note: Option<String>,
}

impl From<drift_candidate::Model> for DriftCandidate {
    fn from(model: drift_candidate::Model) -> Self {
        Self {
            id: model.id,
            resource_id: model.resource_id,
            observation_id: model.observation_id,
            snapshot_id: model.snapshot_id,
            path: model.path,
            desired_value: model.desired_value,
            observed_value: model.observed_value,
            status: model.status,
            first_seen_at: model.first_seen_at,
            last_seen_at: model.last_seen_at,
            decision_by_principal_id: model.decision_by_principal_id,
            decided_at: model.decided_at,
            note: model.note,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct DiscoveryRunResult {
    pub observation: DeviceObservation,
    pub snapshot: Option<DeviceSnapshot>,
    pub drift_count: usize,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetDesiredState {
    pub state: Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DriftDecision {
    pub action: String,
    pub note: Option<String>,
}

pub async fn create_credential(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    credential_type: String,
    description: Option<String>,
    payload: Value,
    vault: &CredentialVault,
) -> Result<CredentialSummary, DeviceDiscoveryError> {
    let credential_type = credential_type.trim().to_owned();
    if credential_type.is_empty()
        || credential_type.len() > 80
        || !credential_type
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
    {
        return Err(DeviceDiscoveryError::Invalid(
            "credential_type must be 1 to 80 ASCII letters, digits, '.', '_' or '-'".into(),
        ));
    }
    let description = description
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    if description
        .as_ref()
        .is_some_and(|value| value.chars().count() > 255)
    {
        return Err(DeviceDiscoveryError::Invalid(
            "credential description must be at most 255 characters".into(),
        ));
    }
    let encrypted = vault
        .encrypt(tenant_id, &payload)
        .map_err(DeviceDiscoveryError::Invalid)?;
    let now = Utc::now();
    let model = device_credential::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant_id),
        credential_type: Set(credential_type),
        description: Set(description),
        encrypted_payload: Set(encrypted.ciphertext),
        nonce: Set(encrypted.nonce),
        created_by_principal_id: Set(principal_id),
        created_at: Set(now),
        updated_at: Set(now),
    }
    .insert(db)
    .await?;
    Ok(CredentialSummary {
        id: model.id,
        credential_type: model.credential_type,
        description: model.description,
        created_at: model.created_at,
    })
}

#[derive(Debug, FromQueryResult)]
struct AnsibleManagementAddressBinding {
    resource_count: i64,
    matching_resource_count: i64,
    interface_count: i64,
}

/// Ensures an Ansible endpoint is attached to exactly one Resource through IPAM.
/// IP addresses may intentionally overlap across L2Domains / VRFs; those
/// addresses cannot safely identify an Ansible endpoint without a network
/// namespace selector, so they are rejected as ambiguous.
pub async fn validate_ansible_resource_target_binding(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    resource_id: Uuid,
    target: &Value,
) -> Result<(), DeviceDiscoveryError> {
    let management_address = target
        .get("management_address")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            DeviceDiscoveryError::Invalid(
                "Ansible authorization requires a Resource-assigned management_address".into(),
            )
        })?
        .parse::<IpAddr>()
        .map_err(|_| {
            DeviceDiscoveryError::Invalid(
                "Ansible management_address must be a valid IPv4 or IPv6 address".into(),
            )
        })?;

    let statement = Statement::from_sql_and_values(
        db.get_database_backend(),
        "SELECT \
            COUNT(DISTINCT interface.resource_id)::bigint AS resource_count, \
            COUNT(DISTINCT interface.resource_id) FILTER (WHERE interface.resource_id = $2)::bigint AS matching_resource_count, \
            COUNT(DISTINCT interface.id)::bigint AS interface_count \
         FROM ip_addresses address \
         JOIN ip_assignments assignment \
           ON assignment.tenant_id = address.tenant_id AND assignment.ip_address_id = address.id \
         JOIN interfaces interface \
           ON interface.tenant_id = assignment.tenant_id AND interface.id = assignment.interface_id \
         WHERE address.tenant_id = $1 AND address.address = $3::inet \
           AND address.address_type = 'unicast' \
           AND address.management_state <> 'excluded' \
           AND assignment.management_state <> 'excluded'",
        vec![
            tenant_id.into(),
            resource_id.into(),
            management_address.to_string().into(),
        ],
    );
    let binding = db
        .query_one_raw(statement)
        .await?
        .as_ref()
        .map(|row| AnsibleManagementAddressBinding::from_query_result(row, ""))
        .transpose()?
        .ok_or_else(|| {
            DeviceDiscoveryError::Invalid(
                "Ansible management_address is not assigned to this Resource in IPAM".into(),
            )
        })?;
    if binding.resource_count != 1
        || binding.matching_resource_count != 1
        || binding.interface_count != 1
    {
        return Err(DeviceDiscoveryError::Invalid(
            "Ansible management_address must be an unambiguous unicast IPAM address assigned to exactly one Interface on this Resource and no other Resource".into(),
        ));
    }
    Ok(())
}

pub async fn create_authorization(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    input: CreateDiscoveryAuthorization,
    registry: &AdapterRegistry,
) -> Result<DiscoveryAuthorization, DeviceDiscoveryError> {
    let source = discovery_source::Entity::find_by_id(input.source_id)
        .filter(discovery_source::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
        .ok_or(DeviceDiscoveryError::NotFound)?;
    if !source.enabled {
        return Err(DeviceDiscoveryError::Disabled);
    }
    if resource::Entity::find_by_id(input.resource_id)
        .filter(resource::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
        .is_none()
    {
        return Err(DeviceDiscoveryError::NotFound);
    }
    let adapter = registry.get(&source.driver).ok_or_else(|| {
        DeviceDiscoveryError::Adapter(AdapterError::new(
            "adapter_not_found",
            "source driver is not registered",
            false,
        ))
    })?;
    let mut target = input.target.unwrap_or_else(|| json!({}));
    if !target.is_object() || target.to_string().len() > 16 * 1024 {
        return Err(DeviceDiscoveryError::Invalid(
            "discovery target must be an object no larger than 16 KiB".into(),
        ));
    }
    if let Some(object) = target.as_object_mut() {
        object.insert("tenant_id".into(), json!(tenant_id));
        object.insert("resource_id".into(), json!(input.resource_id));
    }
    if source.driver == "ansible-runner" {
        validate_ansible_resource_target_binding(db, tenant_id, input.resource_id, &target).await?;
    }
    let probe = AdapterRequest {
        tenant_id,
        resource_id: input.resource_id,
        requested_capabilities: CapabilitySet::default(),
        protocols: Vec::new(),
        target: target.clone(),
        credential: None,
    };
    let available = adapter.get_capabilities_for(&probe).await;
    let mut capabilities = input.capabilities;
    capabilities.sort();
    capabilities.dedup();
    if capabilities.is_empty() || capabilities.len() > 16 {
        return Err(DeviceDiscoveryError::Invalid(
            "select between 1 and 16 discovery capabilities".into(),
        ));
    }
    if capabilities
        .iter()
        .any(|capability| !capability.starts_with("discovery.") && capability != "state.read")
    {
        return Err(DeviceDiscoveryError::Invalid(
            "discovery authorizations may contain read capabilities only".into(),
        ));
    }
    for capability in &capabilities {
        if !available.contains(capability) {
            return Err(DeviceDiscoveryError::Adapter(AdapterError::new(
                "capability_unavailable",
                format!(
                    "adapter '{}' does not support '{capability}'",
                    source.driver
                ),
                false,
            )));
        }
    }
    let mut protocols = input
        .protocols
        .into_iter()
        .map(|item| item.trim().to_owned())
        .filter(|item| !item.is_empty())
        .collect::<Vec<_>>();
    protocols.sort();
    protocols.dedup();
    if protocols.is_empty()
        || protocols.len() > 8
        || protocols.iter().any(|protocol| {
            protocol.len() > 80
                || !protocol
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
        })
    {
        return Err(DeviceDiscoveryError::Invalid(
            "select between 1 and 8 valid protocol identifiers".into(),
        ));
    }
    let interval = input.poll_interval_seconds.unwrap_or(3600);
    if !(MIN_POLL_INTERVAL_SECONDS..=MAX_POLL_INTERVAL_SECONDS).contains(&interval) {
        return Err(DeviceDiscoveryError::Invalid(
            "poll_interval_seconds must be between 300 and 86400".into(),
        ));
    }
    let read_allowed = input.read_allowed.unwrap_or(true);
    let config_change_allowed = input.config_change_allowed.unwrap_or(false);
    if !read_allowed && config_change_allowed {
        return Err(DeviceDiscoveryError::Invalid(
            "configuration changes require read permission".into(),
        ));
    }
    if let Some(credential_id) = input.credential_id
        && device_credential::Entity::find_by_id(credential_id)
            .filter(device_credential::Column::TenantId.eq(tenant_id))
            .one(db)
            .await?
            .is_none()
    {
        return Err(DeviceDiscoveryError::NotFound);
    }
    let now = Utc::now();
    let model = discovery_authorization::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant_id),
        source_id: Set(input.source_id),
        resource_id: Set(input.resource_id),
        adapter_id: Set(source.driver),
        protocols: Set(Value::Array(
            protocols.into_iter().map(Value::String).collect(),
        )),
        capabilities: Set(Value::Array(
            capabilities.into_iter().map(Value::String).collect(),
        )),
        target: Set(target),
        credential_id: Set(input.credential_id),
        poll_interval_seconds: Set(interval),
        read_allowed: Set(read_allowed),
        config_change_allowed: Set(config_change_allowed),
        enabled: Set(true),
        next_run_at: Set(now),
        consecutive_failures: Set(0),
        last_error_code: Set(None),
        last_error_message: Set(None),
        lease_until: Set(None),
        lease_owner: Set(None),
        created_by_principal_id: Set(principal_id),
        created_at: Set(now),
        updated_at: Set(now),
    }
    .insert(db)
    .await?;
    Ok(model.into())
}

pub async fn list_authorizations(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<DiscoveryAuthorization>, DbErr> {
    let items = discovery_authorization::Entity::find()
        .filter(discovery_authorization::Column::TenantId.eq(tenant_id))
        .order_by_asc(discovery_authorization::Column::CreatedAt)
        .limit(limit.min(MAX_LIST_LIMIT))
        .all(db)
        .await?;
    Ok(items.into_iter().map(Into::into).collect())
}

pub async fn update_authorization(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    authorization_id: Uuid,
    input: UpdateDiscoveryAuthorization,
    registry: &AdapterRegistry,
) -> Result<DiscoveryAuthorization, DeviceDiscoveryError> {
    let model = get_authorization(db, tenant_id, authorization_id).await?;
    let read_allowed = input.read_allowed.unwrap_or(model.read_allowed);
    let config_change_allowed = input
        .config_change_allowed
        .unwrap_or(model.config_change_allowed);
    if config_change_allowed && !read_allowed {
        return Err(DeviceDiscoveryError::Invalid(
            "configuration change permission requires read permission".into(),
        ));
    }
    let interval = input
        .poll_interval_seconds
        .unwrap_or(model.poll_interval_seconds);
    if !(MIN_POLL_INTERVAL_SECONDS..=MAX_POLL_INTERVAL_SECONDS).contains(&interval) {
        return Err(DeviceDiscoveryError::Invalid(
            "poll_interval_seconds must be between 300 and 86400".into(),
        ));
    }
    let mut target = input.target.unwrap_or_else(|| model.target.clone());
    if !target.is_object() || target.to_string().len() > 16 * 1024 {
        return Err(DeviceDiscoveryError::Invalid(
            "discovery target must be an object no larger than 16 KiB".into(),
        ));
    }
    if let Some(object) = target.as_object_mut() {
        object.insert("tenant_id".into(), json!(tenant_id));
        object.insert("resource_id".into(), json!(model.resource_id));
    }
    let source = discovery_source::Entity::find_by_id(model.source_id)
        .filter(discovery_source::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
        .ok_or(DeviceDiscoveryError::NotFound)?;
    if source.driver == "ansible-runner" {
        validate_ansible_resource_target_binding(db, tenant_id, model.resource_id, &target).await?;
    }
    let adapter = registry.get(&source.driver).ok_or_else(|| {
        DeviceDiscoveryError::Adapter(AdapterError::new(
            "adapter_not_found",
            "source driver is not registered",
            false,
        ))
    })?;
    let capability_probe = AdapterRequest {
        tenant_id,
        resource_id: model.resource_id,
        requested_capabilities: CapabilitySet::default(),
        protocols: model
            .protocols
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        target: target.clone(),
        credential: None,
    };
    let available = adapter.get_capabilities_for(&capability_probe).await;
    let requested = model
        .capabilities
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    if requested
        .iter()
        .any(|capability| !available.contains(capability))
    {
        return Err(DeviceDiscoveryError::Adapter(AdapterError::new(
            "capability_unavailable",
            "updated discovery target does not support all configured read capabilities",
            false,
        )));
    }
    let now = Utc::now();
    let enabled = input.enabled.unwrap_or(model.enabled);
    let next_run_at = if enabled {
        now
    } else {
        now + chrono::Duration::seconds(interval as i64)
    };
    // Do not write a stale ActiveModel here: a scheduler worker may have
    // claimed the row since it was read above. The conditional UPDATE makes
    // authorization edits mutually exclusive with a live discovery lease
    // and only touches the fields this API is allowed to change.
    let updated = discovery_authorization::Entity::update_many()
        .col_expr(
            discovery_authorization::Column::Enabled,
            Expr::value(enabled),
        )
        .col_expr(
            discovery_authorization::Column::ReadAllowed,
            Expr::value(read_allowed),
        )
        .col_expr(
            discovery_authorization::Column::ConfigChangeAllowed,
            Expr::value(config_change_allowed),
        )
        .col_expr(
            discovery_authorization::Column::PollIntervalSeconds,
            Expr::value(interval),
        )
        .col_expr(discovery_authorization::Column::Target, Expr::value(target))
        .col_expr(
            discovery_authorization::Column::NextRunAt,
            Expr::value(next_run_at),
        )
        .col_expr(
            discovery_authorization::Column::LeaseUntil,
            Expr::value(None::<DateTime<Utc>>),
        )
        .col_expr(
            discovery_authorization::Column::LeaseOwner,
            Expr::value(None::<Uuid>),
        )
        .col_expr(discovery_authorization::Column::UpdatedAt, Expr::value(now))
        .filter(discovery_authorization::Column::Id.eq(authorization_id))
        .filter(discovery_authorization::Column::TenantId.eq(tenant_id))
        .filter(
            Condition::any()
                .add(discovery_authorization::Column::LeaseUntil.is_null())
                .add(discovery_authorization::Column::LeaseUntil.lt(now)),
        )
        .exec(db)
        .await?;
    if updated.rows_affected == 0 {
        return Err(DeviceDiscoveryError::AlreadyRunning);
    }
    get_authorization(db, tenant_id, authorization_id)
        .await
        .map(Into::into)
}

pub async fn get_authorization(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    authorization_id: Uuid,
) -> Result<discovery_authorization::Model, DeviceDiscoveryError> {
    discovery_authorization::Entity::find_by_id(authorization_id)
        .filter(discovery_authorization::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
        .ok_or(DeviceDiscoveryError::NotFound)
}

/// Resolve an encrypted credential through an enabled authorization that
/// targets this exact tenant and Resource. Configuration callers must request
/// the separate configuration-change grant and still enforce Plan approval.
pub async fn load_authorized_credential(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    resource_id: Uuid,
    authorization_id: Uuid,
    for_configuration: bool,
    vault: Option<&CredentialVault>,
) -> Result<Option<crate::vault::SecretValue>, DeviceDiscoveryError> {
    let authorization = get_authorization(db, tenant_id, authorization_id).await?;
    if authorization.resource_id != resource_id {
        return Err(DeviceDiscoveryError::NotFound);
    }
    if !authorization.enabled || !authorization.read_allowed {
        return Err(DeviceDiscoveryError::Disabled);
    }
    if for_configuration && !authorization.config_change_allowed {
        return Err(DeviceDiscoveryError::NotAuthorized);
    }
    let Some(credential_id) = authorization.credential_id else {
        return Ok(None);
    };
    let vault = vault.ok_or(DeviceDiscoveryError::VaultUnavailable)?;
    let stored = device_credential::Entity::find_by_id(credential_id)
        .filter(device_credential::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
        .ok_or(DeviceDiscoveryError::NotFound)?;
    let secret = vault
        .decrypt(tenant_id, &stored.encrypted_payload, &stored.nonce)
        .map_err(|_| {
            DeviceDiscoveryError::Invalid("stored credential could not be decrypted".into())
        })?;
    Ok(Some(secret))
}

pub async fn run_authorization(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    authorization_id: Uuid,
    registry: &AdapterRegistry,
    vault: Option<&CredentialVault>,
) -> Result<DiscoveryRunResult, DeviceDiscoveryError> {
    let authorization = get_authorization(db, tenant_id, authorization_id).await?;
    if !authorization.enabled || !authorization.read_allowed {
        return Err(DeviceDiscoveryError::Disabled);
    }
    let (lease_until, lease_owner) = claim_authorization(db, &authorization)
        .await?
        .ok_or(DeviceDiscoveryError::AlreadyRunning)?;
    let protocols = authorization
        .protocols
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let protocol = if protocols.is_empty() {
        "unknown".to_owned()
    } else {
        protocols.join(",")
    };
    let source = discovery_source::Entity::find_by_id(authorization.source_id)
        .filter(discovery_source::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?;
    let Some(source) = source else {
        return record_failed_observation(
            db,
            &authorization,
            lease_until,
            lease_owner,
            &protocol,
            AdapterError::new(
                "discovery_source_not_found",
                "configured discovery source no longer exists",
                false,
            ),
        )
        .await;
    };
    if !source.enabled {
        update_next_run(db, &authorization, lease_until, lease_owner).await?;
        return Err(DeviceDiscoveryError::Disabled);
    }
    if source.driver == "ansible-runner"
        && validate_ansible_resource_target_binding(
            db,
            tenant_id,
            authorization.resource_id,
            &authorization.target,
        )
        .await
        .is_err()
    {
        return record_failed_observation(
            db,
            &authorization,
            lease_until,
            lease_owner,
            &protocol,
            AdapterError::new(
                "ansible_target_mismatch",
                "Ansible management_address no longer maps uniquely to this Resource in IPAM",
                false,
            ),
        )
        .await;
    }
    let Some(adapter) = registry.get(&authorization.adapter_id) else {
        return record_failed_observation(
            db,
            &authorization,
            lease_until,
            lease_owner,
            &protocol,
            AdapterError::new(
                "adapter_not_found",
                "configured adapter is not registered",
                false,
            ),
        )
        .await;
    };
    let requested = match json_string_set(&authorization.capabilities) {
        Ok(requested) => requested,
        Err(error) => {
            return record_failed_observation(
                db,
                &authorization,
                lease_until,
                lease_owner,
                &protocol,
                AdapterError::new("invalid_capabilities", safe_error_summary(&error), false),
            )
            .await;
        }
    };
    let probe = AdapterRequest {
        tenant_id,
        resource_id: authorization.resource_id,
        requested_capabilities: CapabilitySet::default(),
        protocols: protocols.clone(),
        target: {
            let mut target = authorization.target.clone();
            if let Some(object) = target.as_object_mut() {
                object.insert("tenant_id".into(), json!(tenant_id));
                object.insert("resource_id".into(), json!(authorization.resource_id));
            }
            target
        },
        credential: None,
    };
    let available = adapter.get_capabilities_for(&probe).await;
    let missing = requested
        .iter()
        .filter(|capability| !available.contains(capability))
        .cloned()
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        let error = AdapterError::new(
            "capability_unavailable",
            format!(
                "configured capabilities are unavailable: {}",
                missing.join(", ")
            ),
            false,
        );
        return record_failed_observation(
            db,
            &authorization,
            lease_until,
            lease_owner,
            &protocol,
            error,
        )
        .await;
    }
    let credential = if let Some(credential_id) = authorization.credential_id {
        let Some(vault) = vault else {
            return record_failed_observation(
                db,
                &authorization,
                lease_until,
                lease_owner,
                &protocol,
                AdapterError::new(
                    "credential_vault_unavailable",
                    "credential vault is not configured",
                    false,
                ),
            )
            .await;
        };
        let stored = device_credential::Entity::find_by_id(credential_id)
            .filter(device_credential::Column::TenantId.eq(tenant_id))
            .one(db)
            .await?;
        let Some(stored) = stored else {
            return record_failed_observation(
                db,
                &authorization,
                lease_until,
                lease_owner,
                &protocol,
                AdapterError::new(
                    "credential_not_found",
                    "configured credential no longer exists",
                    false,
                ),
            )
            .await;
        };
        let secret = match vault.decrypt(tenant_id, &stored.encrypted_payload, &stored.nonce) {
            Ok(secret) => secret,
            Err(_) => {
                return record_failed_observation(
                    db,
                    &authorization,
                    lease_until,
                    lease_owner,
                    &protocol,
                    AdapterError::new(
                        "credential_decryption_failed",
                        "stored credential could not be decrypted",
                        false,
                    ),
                )
                .await;
            }
        };
        Some(secret)
    } else {
        None
    };
    let request = AdapterRequest {
        requested_capabilities: CapabilitySet::new(requested),
        credential,
        ..probe
    };
    let result = match adapter.discover(&request).await {
        Ok(mut result) => {
            if let Some(credential) = request.credential.as_ref() {
                credential.redact(&mut result.data);
            }
            Ok(result)
        }
        Err(mut error) => {
            if let Some(credential) = request.credential.as_ref() {
                credential.redact_string(&mut error.message);
            }
            Err(error)
        }
    };
    drop(request);
    match result {
        Ok(result) => {
            let normalized = match sanitize_observed_data(result.data) {
                Ok(normalized) => normalized,
                Err(DeviceDiscoveryError::Invalid(message)) => {
                    return record_failed_observation(
                        db,
                        &authorization,
                        lease_until,
                        lease_owner,
                        &protocol,
                        AdapterError::new("invalid_observation", message, false),
                    )
                    .await;
                }
                Err(error) => return Err(error),
            };
            let normalized =
                project_ipam_interface_address_states(db, &authorization, normalized).await?;
            persist_successful_observation(
                db,
                &authorization,
                lease_until,
                lease_owner,
                &protocol,
                normalized,
            )
            .await
        }
        Err(error) => {
            record_failed_observation(
                db,
                &authorization,
                lease_until,
                lease_owner,
                &protocol,
                error,
            )
            .await
        }
    }
}

#[derive(FromQueryResult)]
struct AssignedInterfaceAddress {
    address: String,
    prefix_length: i32,
    assignment_count: i64,
    address_type: String,
    address_management_state: String,
    assignment_management_state: String,
    prefix_management_state: Option<String>,
    interface_vrf_matches: bool,
    prefix_vrf_matches: bool,
    prefix_l2_matches: bool,
    l2_membership_exists: bool,
    address_in_prefix: Option<bool>,
    prefix_exists: bool,
}

#[derive(FromQueryResult)]
struct InterfaceNameCount {
    count: i64,
}

/// Add an IPAM-keyed address projection to the immutable Observation.
/// The value at each CIDR is `static`, `dynamic`, `ambiguous`, `absent`, or `unmanaged`.
/// Keys are scoped to the single Interface selected by the Authorization, so
/// an IPv6 link-local address on another Interface is never considered equal.
pub(crate) async fn project_ipam_interface_address_states(
    db: &DatabaseConnection,
    authorization: &discovery_authorization::Model,
    mut observed: Value,
) -> Result<Value, DeviceDiscoveryError> {
    let Some(interface_name) = authorization
        .target
        .get("interface")
        .and_then(Value::as_str)
    else {
        return Ok(observed);
    };
    let tenant_id = authorization.tenant_id;
    let resource_id = authorization.resource_id;
    let interface_count: InterfaceNameCount = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM interfaces WHERE tenant_id=$1 AND resource_id=$2 AND name=$3",
            vec![tenant_id.into(), resource_id.into(), interface_name.into()],
        ))
        .await?
        .ok_or_else(|| DbErr::Custom("Interface identity query returned no row".into()))
        .map(|row| InterfaceNameCount::from_query_result(&row, ""))??;
    if interface_count.count != 1 {
        return Ok(observed);
    }

    let assignments = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT host(address.address) AS address, \
                    COALESCE(masklen(prefix.prefix), CASE family(address.address) WHEN 4 THEN 32 ELSE 128 END)::integer AS prefix_length, \
                    count(*) OVER (PARTITION BY host(address.address), COALESCE(masklen(prefix.prefix), CASE family(address.address) WHEN 4 THEN 32 ELSE 128 END), assignment.l2_domain_id, assignment.vrf_id)::bigint AS assignment_count, \
                    address.address_type, address.management_state AS address_management_state, \
                    assignment.management_state AS assignment_management_state, prefix.management_state AS prefix_management_state, \
                    interface.vrf_id IS NOT DISTINCT FROM assignment.vrf_id AS interface_vrf_matches, \
                    (prefix.id IS NOT NULL AND prefix.vrf_id IS NOT DISTINCT FROM assignment.vrf_id) AS prefix_vrf_matches, \
                    (prefix.id IS NOT NULL AND (prefix.l2_domain_id IS NULL OR prefix.l2_domain_id=assignment.l2_domain_id)) AS prefix_l2_matches, \
                    EXISTS (SELECT 1 FROM interface_l2_domain_memberships membership WHERE membership.tenant_id=assignment.tenant_id AND membership.interface_id=assignment.interface_id AND membership.l2_domain_id=assignment.l2_domain_id) AS l2_membership_exists, \
                    (prefix.id IS NOT NULL AND address.address <<= prefix.prefix) AS address_in_prefix, (prefix.id IS NOT NULL) AS prefix_exists \
             FROM ip_assignments assignment \
             JOIN ip_addresses address ON address.tenant_id=assignment.tenant_id AND address.id=assignment.ip_address_id \
             LEFT JOIN ip_prefixes prefix ON prefix.tenant_id=assignment.tenant_id AND prefix.id=assignment.prefix_id \
             JOIN interfaces interface ON interface.tenant_id=assignment.tenant_id AND interface.id=assignment.interface_id \
             WHERE assignment.tenant_id=$1 AND interface.resource_id=$2 AND interface.name=$3 \
             ORDER BY address.address, prefix_length, assignment.id",
            vec![tenant_id.into(), resource_id.into(), interface_name.into()],
        ))
        .await?
        .iter()
        .map(|row| AssignedInterfaceAddress::from_query_result(row, ""))
        .collect::<Result<Vec<_>, _>>()?;

    let raw_addresses = observed
        .get("addresses")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|item| item.get("ifname").and_then(Value::as_str) == Some(interface_name))
        .collect::<Vec<_>>();
    let mut projected = serde_json::Map::new();
    for assignment in assignments {
        let Ok(address) = assignment.address.parse::<IpAddr>() else {
            continue;
        };
        let maximum_prefix = if address.is_ipv4() { 32 } else { 128 };
        if assignment.prefix_length < 0 || assignment.prefix_length > maximum_prefix {
            continue;
        }
        let cidr = format!("{address}/{}", assignment.prefix_length);
        let matching_records = raw_addresses
            .iter()
            .flat_map(|record| {
                record
                    .get("addr_info")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
            })
            .filter(|record| crate::adapters::address_record_matches(record, &cidr))
            .collect::<Vec<_>>();
        let state = if assignment.assignment_count != 1 || matching_records.len() > 1 {
            "ambiguous"
        } else if assignment.address_type != "unicast"
            || assignment.address_management_state != "managed"
            || assignment.assignment_management_state != "managed"
            || assignment.prefix_management_state.as_deref() != Some("managed")
            || !assignment.interface_vrf_matches
            || !assignment.prefix_vrf_matches
            || !assignment.prefix_l2_matches
            || !assignment.l2_membership_exists
            || assignment.address_in_prefix != Some(true)
            || !assignment.prefix_exists
        {
            "unmanaged"
        } else if let Some(record) = matching_records.first() {
            if crate::adapters::validate_static_address_record(record).is_ok() {
                "static"
            } else {
                "dynamic"
            }
        } else {
            "absent"
        };
        let state = if projected.contains_key(&cidr) {
            "ambiguous"
        } else {
            state
        };
        projected.insert(cidr, json!(state));
    }
    if !observed.get("network").is_some_and(Value::is_object) {
        observed["network"] = json!({});
    }
    observed["network"]["addresses"] = Value::Object(projected);
    Ok(observed)
}

async fn persist_successful_observation(
    db: &DatabaseConnection,
    authorization: &discovery_authorization::Model,
    lease_until: DateTime<Utc>,
    lease_owner: Uuid,
    protocol: &str,
    normalized: Value,
) -> Result<DiscoveryRunResult, DeviceDiscoveryError> {
    // The adapter may have taken long enough for its lease to expire. Lock
    // and validate the exact owner inside the same transaction as every
    // Observation / Snapshot / Drift write. A competing Core cannot reclaim
    // the lease between this check and commit.
    let transaction = db.begin().await?;
    let Some(current_authorization) = lock_owned_authorization_lease(
        &transaction,
        authorization.tenant_id,
        authorization.id,
        lease_until,
        lease_owner,
    )
    .await?
    else {
        transaction.rollback().await?;
        return Err(DeviceDiscoveryError::AlreadyRunning);
    };
    let now = Utc::now();
    let observation = device_observation::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(authorization.tenant_id),
        authorization_id: Set(authorization.id),
        resource_id: Set(authorization.resource_id),
        adapter_id: Set(authorization.adapter_id.clone()),
        protocol: Set(protocol.to_owned()),
        observed_at: Set(now),
        received_at: Set(now),
        success: Set(true),
        normalized_data: Set(normalized.clone()),
        error_code: Set(None),
        error_message: Set(None),
    }
    .insert(&transaction)
    .await?;
    let snapshot = device_snapshot::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(authorization.tenant_id),
        resource_id: Set(authorization.resource_id),
        observation_id: Set(observation.id),
        normalized_data: Set(normalized.clone()),
        created_at: Set(now),
    }
    .insert(&transaction)
    .await?;
    let drift_count = reconcile_drift(
        &transaction,
        authorization.tenant_id,
        authorization.resource_id,
        &observation,
        &snapshot,
        &normalized,
    )
    .await?;
    update_next_run(
        &transaction,
        &current_authorization,
        lease_until,
        lease_owner,
    )
    .await?;
    transaction.commit().await?;
    Ok(DiscoveryRunResult {
        observation: observation.into(),
        snapshot: Some(snapshot.into()),
        drift_count,
    })
}

async fn record_failed_observation(
    db: &DatabaseConnection,
    authorization: &discovery_authorization::Model,
    lease_until: DateTime<Utc>,
    lease_owner: Uuid,
    protocol: &str,
    error: AdapterError,
) -> Result<DiscoveryRunResult, DeviceDiscoveryError> {
    let transaction = db.begin().await?;
    let Some(current_authorization) = lock_owned_authorization_lease(
        &transaction,
        authorization.tenant_id,
        authorization.id,
        lease_until,
        lease_owner,
    )
    .await?
    else {
        transaction.rollback().await?;
        return Err(DeviceDiscoveryError::AlreadyRunning);
    };
    let now = Utc::now();
    let message = sanitize_error_message(&error.message);
    let error_code = error.code.clone();
    let retryable = error.retryable;
    let failures = current_authorization.consecutive_failures.saturating_add(1);
    let delay = discovery_retry_delay(
        current_authorization.poll_interval_seconds,
        failures,
        retryable,
    );
    let observation = device_observation::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(authorization.tenant_id),
        authorization_id: Set(authorization.id),
        resource_id: Set(authorization.resource_id),
        adapter_id: Set(authorization.adapter_id.clone()),
        protocol: Set(protocol.to_owned()),
        observed_at: Set(now),
        received_at: Set(now),
        success: Set(false),
        normalized_data: Set(json!({})),
        error_code: Set(Some(error.code)),
        error_message: Set(Some(message.clone())),
    }
    .insert(&transaction)
    .await?;
    // A worker may finish after its lease expired and another Core claimed
    // the authorization. Only the owner of this exact lease may update the
    // scheduler counters or release it; never overwrite newer row contents
    // from the Model snapshot loaded before discovery started.
    let result = discovery_authorization::Entity::update_many()
        .col_expr(
            discovery_authorization::Column::ConsecutiveFailures,
            Expr::value(failures),
        )
        .col_expr(
            discovery_authorization::Column::LastErrorCode,
            Expr::value(Some(error_code)),
        )
        .col_expr(
            discovery_authorization::Column::LastErrorMessage,
            Expr::value(Some(message)),
        )
        .col_expr(
            discovery_authorization::Column::LeaseUntil,
            Expr::value(None::<DateTime<Utc>>),
        )
        .col_expr(
            discovery_authorization::Column::LeaseOwner,
            Expr::value(None::<Uuid>),
        )
        .col_expr(
            discovery_authorization::Column::NextRunAt,
            Expr::value(now + chrono::Duration::seconds(delay)),
        )
        .filter(discovery_authorization::Column::Id.eq(authorization.id))
        .filter(discovery_authorization::Column::TenantId.eq(authorization.tenant_id))
        .filter(discovery_authorization::Column::LeaseUntil.eq(lease_until))
        .filter(discovery_authorization::Column::LeaseOwner.eq(lease_owner))
        .filter(discovery_authorization::Column::LeaseUntil.gt(now))
        .exec(&transaction)
        .await?;
    if result.rows_affected != 1 {
        transaction.rollback().await?;
        return Err(DeviceDiscoveryError::AlreadyRunning);
    }
    transaction.commit().await?;
    Ok(DiscoveryRunResult {
        observation: observation.into(),
        snapshot: None,
        drift_count: 0,
    })
}

async fn update_next_run(
    db: &impl ConnectionTrait,
    authorization: &discovery_authorization::Model,
    lease_until: DateTime<Utc>,
    lease_owner: Uuid,
) -> Result<(), DbErr> {
    let now = Utc::now();
    let result = discovery_authorization::Entity::update_many()
        .col_expr(
            discovery_authorization::Column::NextRunAt,
            Expr::value(
                now + chrono::Duration::seconds(authorization.poll_interval_seconds as i64),
            ),
        )
        .col_expr(
            discovery_authorization::Column::ConsecutiveFailures,
            Expr::value(0),
        )
        .col_expr(
            discovery_authorization::Column::LastErrorCode,
            Expr::value(None::<String>),
        )
        .col_expr(
            discovery_authorization::Column::LastErrorMessage,
            Expr::value(None::<String>),
        )
        .col_expr(
            discovery_authorization::Column::LeaseUntil,
            Expr::value(None::<DateTime<Utc>>),
        )
        .col_expr(
            discovery_authorization::Column::LeaseOwner,
            Expr::value(None::<Uuid>),
        )
        .filter(discovery_authorization::Column::Id.eq(authorization.id))
        .filter(discovery_authorization::Column::TenantId.eq(authorization.tenant_id))
        .filter(discovery_authorization::Column::LeaseUntil.eq(lease_until))
        .filter(discovery_authorization::Column::LeaseOwner.eq(lease_owner))
        .filter(discovery_authorization::Column::LeaseUntil.gt(now))
        .exec(db)
        .await?;
    if result.rows_affected != 1 {
        return Err(DbErr::Custom("discovery lease ownership was lost".into()));
    }
    Ok(())
}

async fn lock_owned_authorization_lease(
    transaction: &DatabaseTransaction,
    tenant_id: Uuid,
    authorization_id: Uuid,
    lease_until: DateTime<Utc>,
    lease_owner: Uuid,
) -> Result<Option<discovery_authorization::Model>, DbErr> {
    discovery_authorization::Entity::find()
        .filter(discovery_authorization::Column::Id.eq(authorization_id))
        .filter(discovery_authorization::Column::TenantId.eq(tenant_id))
        .filter(discovery_authorization::Column::LeaseUntil.eq(lease_until))
        .filter(discovery_authorization::Column::LeaseOwner.eq(lease_owner))
        .filter(discovery_authorization::Column::LeaseUntil.gt(Utc::now()))
        .lock_exclusive()
        .one(transaction)
        .await
}

fn discovery_retry_delay(poll_interval_seconds: i32, failures: i32, retryable: bool) -> i64 {
    let base = i64::from(
        poll_interval_seconds.clamp(MIN_POLL_INTERVAL_SECONDS, MAX_POLL_INTERVAL_SECONDS),
    );
    let max = i64::from(MAX_POLL_INTERVAL_SECONDS);
    if !retryable {
        return base.max(6 * 60 * 60).min(max);
    }
    let exponent = failures.saturating_sub(1).clamp(0, 16) as u32;
    base.saturating_mul(1_i64 << exponent).min(max)
}

async fn claim_authorization(
    db: &DatabaseConnection,
    authorization: &discovery_authorization::Model,
) -> Result<Option<(DateTime<Utc>, Uuid)>, DbErr> {
    // PostgreSQL TIMESTAMPTZ stores microseconds. Keep the in-memory token
    // timestamp at the same precision so the value returned to the worker is
    // exactly the persisted lease timestamp, including equality checks.
    let current_time = Utc::now();
    let now = DateTime::<Utc>::from_timestamp_micros(current_time.timestamp_micros())
        .expect("current UTC timestamp fits PostgreSQL microsecond precision");
    let lease_until = now + chrono::Duration::minutes(5);
    let lease_owner = Uuid::new_v4();
    let result = discovery_authorization::Entity::update_many()
        .col_expr(
            discovery_authorization::Column::LeaseUntil,
            Expr::value(lease_until),
        )
        .col_expr(
            discovery_authorization::Column::LeaseOwner,
            Expr::value(lease_owner),
        )
        .filter(discovery_authorization::Column::Id.eq(authorization.id))
        .filter(discovery_authorization::Column::TenantId.eq(authorization.tenant_id))
        // Do not start work from a stale configuration read if an update was
        // committed between get_authorization() and this atomic claim.
        .filter(discovery_authorization::Column::UpdatedAt.eq(authorization.updated_at))
        .filter(discovery_authorization::Column::Enabled.eq(true))
        .filter(discovery_authorization::Column::ReadAllowed.eq(true))
        .filter(
            Condition::any()
                .add(discovery_authorization::Column::LeaseUntil.is_null())
                .add(discovery_authorization::Column::LeaseUntil.lt(now)),
        )
        .exec(db)
        .await?;
    Ok((result.rows_affected == 1).then_some((lease_until, lease_owner)))
}

pub async fn list_observations(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    resource_id: Uuid,
    limit: u64,
) -> Result<Vec<DeviceObservation>, DbErr> {
    let items = device_observation::Entity::find()
        .filter(device_observation::Column::TenantId.eq(tenant_id))
        .filter(device_observation::Column::ResourceId.eq(resource_id))
        .order_by_desc(device_observation::Column::ReceivedAt)
        .limit(limit.min(MAX_LIST_LIMIT))
        .all(db)
        .await?;
    Ok(items.into_iter().map(Into::into).collect())
}

pub async fn list_snapshots(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    resource_id: Uuid,
    limit: u64,
) -> Result<Vec<DeviceSnapshot>, DbErr> {
    let items = device_snapshot::Entity::find()
        .filter(device_snapshot::Column::TenantId.eq(tenant_id))
        .filter(device_snapshot::Column::ResourceId.eq(resource_id))
        .order_by_desc(device_snapshot::Column::CreatedAt)
        .limit(limit.min(MAX_LIST_LIMIT))
        .all(db)
        .await?;
    Ok(items.into_iter().map(Into::into).collect())
}

pub async fn list_drift(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    resource_id: Uuid,
    limit: u64,
) -> Result<Vec<DriftCandidate>, DbErr> {
    let items = drift_candidate::Entity::find()
        .filter(drift_candidate::Column::TenantId.eq(tenant_id))
        .filter(drift_candidate::Column::ResourceId.eq(resource_id))
        .order_by_desc(drift_candidate::Column::LastSeenAt)
        .limit(limit.min(MAX_LIST_LIMIT))
        .all(db)
        .await?;
    Ok(items.into_iter().map(Into::into).collect())
}

pub async fn set_desired_state(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    resource_id: Uuid,
    principal_id: Uuid,
    mut state: Value,
) -> Result<Value, DeviceDiscoveryError> {
    if !state.is_object() {
        return Err(DeviceDiscoveryError::Invalid(
            "desired state must be a JSON object".into(),
        ));
    }
    if contains_sensitive_key(&state) {
        return Err(DeviceDiscoveryError::Invalid(
            "desired state must not contain credentials, tokens, passwords or private keys".into(),
        ));
    }
    if serde_json::to_vec(&state).map_or(true, |data| data.len() > MAX_STATE_BYTES) {
        return Err(DeviceDiscoveryError::Invalid(
            "desired state exceeds the 512 KiB limit".into(),
        ));
    }
    state = canonicalize_json(state);
    if resource::Entity::find_by_id(resource_id)
        .filter(resource::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
        .is_none()
    {
        return Err(DeviceDiscoveryError::NotFound);
    }
    let now = Utc::now();
    // One PostgreSQL statement serializes first-write and update races. The
    // version increment is performed by the database, never by a stale model.
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resource_desired_states \
             (id,tenant_id,resource_id,state,version,updated_by_principal_id,created_at,updated_at) \
         VALUES ($1,$2,$3,$4::jsonb,1,$5,$6,$6) \
         ON CONFLICT (tenant_id,resource_id) DO UPDATE SET \
             state=EXCLUDED.state, \
             version=resource_desired_states.version + 1, \
             updated_by_principal_id=EXCLUDED.updated_by_principal_id, \
             updated_at=EXCLUDED.updated_at",
        vec![
            Uuid::new_v4().into(),
            tenant_id.into(),
            resource_id.into(),
            state.to_string().into(),
            principal_id.into(),
            now.into(),
        ],
    ))
    .await?;
    let model = resource_desired_state::Entity::find()
        .filter(resource_desired_state::Column::TenantId.eq(tenant_id))
        .filter(resource_desired_state::Column::ResourceId.eq(resource_id))
        .one(db)
        .await?
        .ok_or(DeviceDiscoveryError::NotFound)?;
    Ok(
        json!({"resource_id": model.resource_id, "state": model.state, "version": model.version, "updated_at": model.updated_at}),
    )
}

pub async fn get_desired_state(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    resource_id: Uuid,
) -> Result<Option<Value>, DbErr> {
    Ok(resource_desired_state::Entity::find()
        .filter(resource_desired_state::Column::TenantId.eq(tenant_id))
        .filter(resource_desired_state::Column::ResourceId.eq(resource_id)).one(db).await?
        .map(|model| json!({"resource_id": model.resource_id, "state": model.state, "version": model.version, "updated_at": model.updated_at})))
}

async fn reconcile_drift(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
    observation: &device_observation::Model,
    snapshot: &device_snapshot::Model,
    observed: &Value,
) -> Result<usize, DeviceDiscoveryError> {
    let Some(desired) = resource_desired_state::Entity::find()
        .filter(resource_desired_state::Column::TenantId.eq(tenant_id))
        .filter(resource_desired_state::Column::ResourceId.eq(resource_id))
        .one(db)
        .await?
    else {
        return Ok(0);
    };
    let desired_flat = flatten_json(&desired.state);
    let observed_flat = flatten_json(observed);
    // Desired State is partial: fields absent from it are unconstrained.
    // Only compare fields the operator explicitly declared.
    let paths = desired_flat.keys().cloned().collect::<BTreeSet<_>>();
    let now = Utc::now();
    let mut drift_count = 0;
    let mut current_drift_paths = BTreeSet::new();
    for path in &paths {
        let desired_value = desired_flat.get(path).cloned();
        let observed_value = observed_flat.get(path).cloned();
        if desired_value == observed_value {
            continue;
        }
        current_drift_paths.insert(path.clone());
        drift_count += 1;
        let existing = drift_candidate::Entity::find()
            .filter(drift_candidate::Column::TenantId.eq(tenant_id))
            .filter(drift_candidate::Column::ResourceId.eq(resource_id))
            .filter(drift_candidate::Column::Path.eq(path.clone()))
            .one(db)
            .await?;
        if let Some(existing) = existing {
            let values_changed = existing.desired_value != desired_value
                || existing.observed_value != observed_value;
            let previous_status = existing.status.clone();
            if previous_status == "ignored" && !values_changed {
                continue;
            }
            let mut active: drift_candidate::ActiveModel = existing.into();
            active.observation_id = Set(observation.id);
            active.snapshot_id = Set(snapshot.id);
            active.desired_value = Set(desired_value);
            active.observed_value = Set(observed_value);
            active.last_seen_at = Set(now);
            if values_changed || previous_status == "resolved" || previous_status == "accepted" {
                active.status = Set("pending".into());
                active.decision_by_principal_id = Set(None);
                active.decided_at = Set(None);
                active.note = Set(None);
            }
            active.update(db).await?;
        } else {
            drift_candidate::ActiveModel {
                id: Set(Uuid::new_v4()),
                tenant_id: Set(tenant_id),
                resource_id: Set(resource_id),
                observation_id: Set(observation.id),
                snapshot_id: Set(snapshot.id),
                path: Set(path.clone()),
                desired_value: Set(desired_value),
                observed_value: Set(observed_value),
                status: Set("pending".into()),
                first_seen_at: Set(now),
                last_seen_at: Set(now),
                decision_by_principal_id: Set(None),
                decided_at: Set(None),
                note: Set(None),
            }
            .insert(db)
            .await?;
        }
    }
    let open_items = drift_candidate::Entity::find()
        .filter(drift_candidate::Column::TenantId.eq(tenant_id))
        .filter(drift_candidate::Column::ResourceId.eq(resource_id))
        .filter(drift_candidate::Column::Status.is_in([
            "pending",
            "accepted",
            "investigating",
            "plan_requested",
        ]))
        .all(db)
        .await?;
    for item in open_items {
        if !current_drift_paths.contains(&item.path) {
            let mut active: drift_candidate::ActiveModel = item.into();
            active.status = Set("resolved".into());
            active.last_seen_at = Set(now);
            active.update(db).await?;
        }
    }
    Ok(drift_count)
}

pub async fn decide_drift(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    drift_id: Uuid,
    input: DriftDecision,
) -> Result<Value, DeviceDiscoveryError> {
    let action = input.action.trim().to_ascii_lowercase();
    if !["accept", "ignore", "investigate", "plan"].contains(&action.as_str()) {
        return Err(DeviceDiscoveryError::Invalid(
            "action must be accept, ignore, investigate or plan".into(),
        ));
    }
    let note = input
        .note
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    if note
        .as_ref()
        .is_some_and(|value| value.chars().count() > 500)
    {
        return Err(DeviceDiscoveryError::Invalid(
            "note must be at most 500 characters".into(),
        ));
    }

    // Phase 3.3-B: request evidence, the Drift decision, Audit and Outbox are
    // committed together. The fingerprint deliberately excludes the caller so
    // repeat decisions for the same captured evidence resolve to one request.
    if action == "plan" {
        let transaction = db.begin().await?;
        let existing = drift_candidate::Entity::find_by_id(drift_id)
            .filter(drift_candidate::Column::TenantId.eq(tenant_id))
            .lock_exclusive()
            .one(&transaction)
            .await?
            .ok_or(DeviceDiscoveryError::NotFound)?;
        if !["pending", "plan_requested"].contains(&existing.status.as_str()) {
            return Err(DeviceDiscoveryError::Invalid(
                "only pending or already requested Drift can be planned".into(),
            ));
        }
        let desired = resource_desired_state::Entity::find()
            .filter(resource_desired_state::Column::TenantId.eq(tenant_id))
            .filter(resource_desired_state::Column::ResourceId.eq(existing.resource_id))
            .lock_exclusive()
            .one(&transaction)
            .await?
            .ok_or_else(|| {
                DeviceDiscoveryError::Invalid(
                    "resource has no Desired State to plan against".into(),
                )
            })?;
        let observation = device_observation::Entity::find_by_id(existing.observation_id)
            .filter(device_observation::Column::TenantId.eq(tenant_id))
            .filter(device_observation::Column::ResourceId.eq(existing.resource_id))
            .one(&transaction)
            .await?
            .ok_or(DeviceDiscoveryError::NotFound)?;
        if !observation.success {
            return Err(DeviceDiscoveryError::Invalid(
                "plan requests require a successful source Observation".into(),
            ));
        }
        let snapshot = device_snapshot::Entity::find_by_id(existing.snapshot_id)
            .filter(device_snapshot::Column::TenantId.eq(tenant_id))
            .filter(device_snapshot::Column::ResourceId.eq(existing.resource_id))
            .one(&transaction)
            .await?
            .ok_or(DeviceDiscoveryError::NotFound)?;
        if snapshot.observation_id != observation.id
            || snapshot.normalized_data != observation.normalized_data
        {
            return Err(DeviceDiscoveryError::Invalid(
                "Drift Snapshot does not match its immutable source Observation".into(),
            ));
        }
        let authorization =
            discovery_authorization::Entity::find_by_id(observation.authorization_id)
                .filter(discovery_authorization::Column::TenantId.eq(tenant_id))
                .filter(discovery_authorization::Column::ResourceId.eq(existing.resource_id))
                .one(&transaction)
                .await?
                .ok_or(DeviceDiscoveryError::NotFound)?;
        if !authorization.enabled
            || !authorization.read_allowed
            || !authorization.config_change_allowed
        {
            return Err(DeviceDiscoveryError::Invalid(
                "plan requests require an enabled Authorization permitting reads and configuration changes".into(),
            ));
        }
        let authorization_fingerprint =
            crate::reconciliation::authorization_fingerprint(&authorization)
                .map_err(|error| DeviceDiscoveryError::Invalid(error.to_string()))?;
        let desired_state_digest = crate::reconciliation::digest_json(&desired.state)
            .map_err(|error| DeviceDiscoveryError::Invalid(error.to_string()))?;
        let now = Utc::now();
        let request_payload = json!({
            "drift_candidate_id": existing.id,
            "resource_id": existing.resource_id,
            "observation_id": observation.id,
            "snapshot_id": snapshot.id,
            "path": existing.path,
            "desired_value": existing.desired_value,
            "observed_value": existing.observed_value,
            "requested_by_principal_id": principal_id,
            "desired_state_id": desired.id,
            "desired_state_version": desired.version,
            "desired_state_digest": desired_state_digest,
            "discovery_authorization_id": authorization.id,
            "authorization_fingerprint": authorization_fingerprint,
        });
        let fingerprint = crate::reconciliation::request_fingerprint(tenant_id, &request_payload)
            .map_err(|error| DeviceDiscoveryError::Invalid(error.to_string()))?;

        let existing_request = device_plan_request::Entity::find()
            .filter(device_plan_request::Column::TenantId.eq(tenant_id))
            .filter(device_plan_request::Column::RequestFingerprint.eq(Some(fingerprint.clone())))
            .one(&transaction)
            .await?;
        if let Some(request) = existing_request {
            if existing.status != "plan_requested" {
                let mut active: drift_candidate::ActiveModel = existing.into();
                active.status = Set("plan_requested".into());
                active.decision_by_principal_id = Set(Some(principal_id));
                active.decided_at = Set(Some(now));
                active.note = Set(note);
                active.update(&transaction).await?;
            }
            transaction.commit().await?;
            return Ok(json!({
                "drift_id": drift_id,
                "action": action,
                "request_id": request.id,
                "request_fingerprint": fingerprint,
                "deduplicated": true
            }));
        }

        if existing.status == "plan_requested" {
            return Err(DeviceDiscoveryError::Invalid(
                "Drift already has a plan request with different source evidence; refresh Discovery and review the new Drift".into(),
            ));
        }
        let request_id = Uuid::new_v4();
        let request = device_plan_request::ActiveModel {
            id: Set(request_id),
            tenant_id: Set(tenant_id),
            resource_id: Set(existing.resource_id),
            drift_candidate_id: Set(existing.id),
            requested_by_principal_id: Set(principal_id),
            request_payload: Set(request_payload.clone()),
            request_fingerprint: Set(Some(fingerprint.clone())),
            status: Set("pending".into()),
            claim_owner: Set(None),
            lease_until: Set(None),
            claim_generation: Set(0),
            claimed_at: Set(None),
            completed_at: Set(None),
            resource_reconciliation_id: Set(None),
            result_code: Set(None),
            result_message: Set(None),
            created_at: Set(now),
            updated_at: Set(now),
        }
        .insert(&transaction)
        .await?;
        let mut active: drift_candidate::ActiveModel = existing.into();
        active.status = Set("plan_requested".into());
        active.decision_by_principal_id = Set(Some(principal_id));
        active.decided_at = Set(Some(now));
        active.note = Set(note);
        active.update(&transaction).await?;

        let event_payload = json!({
            "request_id": request.id,
            "tenant_id": tenant_id,
            "resource_id": request.resource_id,
            "drift_candidate_id": drift_id,
            "request_fingerprint": fingerprint,
            "status": "pending"
        });
        crate::auth::append_audit(
            &transaction,
            tenant_id,
            Some(principal_id),
            Some(request.resource_id),
            "device_plan_request.created",
            event_payload.clone(),
        )
        .await?;
        crate::jobs::append_outbox_event(
            &transaction,
            tenant_id,
            &format!("device-plan-request:{}:created", request.id),
            "device_plan_request.created",
            "device_plan_request",
            request.id,
            event_payload,
        )
        .await
        .map_err(|error| DeviceDiscoveryError::Invalid(error.to_string()))?;
        transaction.commit().await?;
        return Ok(json!({
            "drift": DriftCandidate::from(
                drift_candidate::Entity::find_by_id(drift_id)
                    .filter(drift_candidate::Column::TenantId.eq(tenant_id))
                    .one(db)
                    .await?
                    .ok_or(DeviceDiscoveryError::NotFound)?
            ),
            "action": action,
            "request_id": request.id,
            "request_fingerprint": fingerprint,
            "deduplicated": false
        }));
    }

    let transaction = db.begin().await?;
    let existing = drift_candidate::Entity::find_by_id(drift_id)
        .filter(drift_candidate::Column::TenantId.eq(tenant_id))
        .lock_exclusive()
        .one(&transaction)
        .await?
        .ok_or(DeviceDiscoveryError::NotFound)?;
    if existing.status == "resolved" {
        return Err(DeviceDiscoveryError::Invalid(
            "resolved drift cannot receive a decision".into(),
        ));
    }

    let now = Utc::now();
    let new_status = match action.as_str() {
        "accept" => {
            let desired = resource_desired_state::Entity::find()
                .filter(resource_desired_state::Column::TenantId.eq(tenant_id))
                .filter(resource_desired_state::Column::ResourceId.eq(existing.resource_id))
                .lock_exclusive()
                .one(&transaction)
                .await?
                .ok_or_else(|| {
                    DeviceDiscoveryError::Invalid(
                        "resource has no Desired State to accept into".into(),
                    )
                })?;
            let updated = match existing.observed_value.clone() {
                Some(observed_value) => {
                    set_json_pointer(desired.state.clone(), &existing.path, observed_value)
                }
                None => remove_json_pointer(desired.state.clone(), &existing.path),
            }
            .ok_or_else(|| {
                DeviceDiscoveryError::Invalid(
                    "drift path cannot be applied to the Desired State".into(),
                )
            })?;
            let next_version = desired.version.checked_add(1).ok_or_else(|| {
                DeviceDiscoveryError::Invalid("Desired State version overflow".into())
            })?;
            let mut active: resource_desired_state::ActiveModel = desired.into();
            active.state = Set(updated);
            active.version = Set(next_version);
            active.updated_by_principal_id = Set(principal_id);
            active.updated_at = Set(now);
            active.update(&transaction).await?;
            "accepted"
        }
        "ignore" => "ignored",
        "investigate" => "investigating",
        _ => unreachable!("action was validated before the transactional decision path"),
    };
    let mut active: drift_candidate::ActiveModel = existing.into();
    active.status = Set(new_status.into());
    active.decision_by_principal_id = Set(Some(principal_id));
    active.decided_at = Set(Some(now));
    active.note = Set(note);
    let updated = active.update(&transaction).await?;
    transaction.commit().await?;
    Ok(json!({"drift": DriftCandidate::from(updated), "action": action}))
}

pub async fn list_config_backups(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    resource_id: Uuid,
    limit: u64,
) -> Result<Vec<Value>, DbErr> {
    let items = device_config_backup::Entity::find()
        .filter(device_config_backup::Column::TenantId.eq(tenant_id))
        .filter(device_config_backup::Column::ResourceId.eq(resource_id))
        .order_by_desc(device_config_backup::Column::CreatedAt)
        .limit(limit.min(MAX_LIST_LIMIT))
        .all(db)
        .await?;
    Ok(items
        .into_iter()
        .map(|item| {
            json!({
                "id": item.id,
                "resource_id": item.resource_id,
                "adapter_id": item.adapter_id,
                "created_by_principal_id": item.created_by_principal_id,
                "created_at": item.created_at,
            })
        })
        .collect())
}

pub async fn get_config_backup(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    resource_id: Uuid,
    backup_id: Uuid,
) -> Result<Value, DeviceDiscoveryError> {
    let item = device_config_backup::Entity::find_by_id(backup_id)
        .filter(device_config_backup::Column::TenantId.eq(tenant_id))
        .filter(device_config_backup::Column::ResourceId.eq(resource_id))
        .one(db)
        .await?
        .ok_or(DeviceDiscoveryError::NotFound)?;
    Ok(json!({
        "id": item.id,
        "resource_id": item.resource_id,
        "adapter_id": item.adapter_id,
        "backup_payload": item.backup_payload,
        "created_at": item.created_at,
    }))
}

pub async fn create_config_backup(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
    resource_id: Uuid,
    adapter_id: &str,
    payload: Value,
) -> Result<Value, DeviceDiscoveryError> {
    let payload = sanitize_observed_data(payload)?;
    let now = Utc::now();
    let model = device_config_backup::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant_id),
        resource_id: Set(resource_id),
        adapter_id: Set(adapter_id.to_owned()),
        backup_payload: Set(payload),
        created_by_principal_id: Set(principal_id),
        created_at: Set(now),
    }
    .insert(db)
    .await?;
    Ok(
        json!({"id": model.id, "resource_id": model.resource_id, "adapter_id": model.adapter_id, "created_at": model.created_at}),
    )
}

pub async fn start_polling(
    db: DatabaseConnection,
    registry: AdapterRegistry,
    vault: Option<Arc<CredentialVault>>,
) {
    tokio::spawn(async move {
        let mut timer = tokio::time::interval(Duration::from_secs(30));
        loop {
            timer.tick().await;
            let due = discovery_authorization::Entity::find()
                .filter(discovery_authorization::Column::Enabled.eq(true))
                .filter(discovery_authorization::Column::ReadAllowed.eq(true))
                .filter(discovery_authorization::Column::NextRunAt.lte(Utc::now()))
                .filter(
                    Condition::any()
                        .add(discovery_authorization::Column::LeaseUntil.is_null())
                        .add(discovery_authorization::Column::LeaseUntil.lt(Utc::now())),
                )
                .order_by_asc(discovery_authorization::Column::NextRunAt)
                .limit(20)
                .all(&db)
                .await;
            let due = match due {
                Ok(items) => items,
                Err(error) => {
                    tracing::error!(%error, "discovery scheduler query failed");
                    continue;
                }
            };
            for authorization in due {
                if let Err(error) = run_authorization(
                    &db,
                    authorization.tenant_id,
                    authorization.id,
                    &registry,
                    vault.as_deref(),
                )
                .await
                {
                    tracing::warn!(authorization_id = %authorization.id, "scheduled discovery failed: {}", safe_error_summary(&error));
                }
            }
        }
    });
}

fn json_string_set(value: &Value) -> Result<Vec<String>, DeviceDiscoveryError> {
    value
        .as_array()
        .ok_or_else(|| DeviceDiscoveryError::Invalid("stored capability list is invalid".into()))?
        .iter()
        .map(|item| {
            item.as_str().map(str::to_owned).ok_or_else(|| {
                DeviceDiscoveryError::Invalid("stored capability identifier is invalid".into())
            })
        })
        .collect()
}

fn sanitize_observed_data(mut value: Value) -> Result<Value, DeviceDiscoveryError> {
    fn redact(value: &mut Value) {
        match value {
            Value::Object(object) => {
                let keys = object
                    .keys()
                    .filter(|key| is_sensitive_key(key))
                    .cloned()
                    .collect::<Vec<_>>();
                for key in keys {
                    object.remove(&key);
                }
                object.values_mut().for_each(redact);
            }
            Value::Array(items) => items.iter_mut().for_each(redact),
            _ => {}
        }
    }
    redact(&mut value);
    if !value.is_object() {
        return Err(DeviceDiscoveryError::Invalid(
            "normalized observation must be a JSON object".into(),
        ));
    }
    if serde_json::to_vec(&value).map_or(true, |data| data.len() > MAX_STATE_BYTES) {
        return Err(DeviceDiscoveryError::Invalid(
            "normalized observation exceeds the 512 KiB limit".into(),
        ));
    }
    Ok(canonicalize_json(value))
}

fn contains_sensitive_key(value: &Value) -> bool {
    match value {
        Value::Object(object) => object
            .iter()
            .any(|(key, value)| is_sensitive_key(key) || contains_sensitive_key(value)),
        Value::Array(items) => items.iter().any(contains_sensitive_key),
        _ => false,
    }
}

fn is_sensitive_key(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    [
        "password",
        "passphrase",
        "secret",
        "token",
        "credential",
        "private_key",
        "privatekey",
        "priv_key",
        "authorization",
        "api_key",
        "apikey",
        "community",
        "auth_key",
        "snmp_v3_auth",
        "snmp_v3_priv",
    ]
    .iter()
    .any(|needle| key.contains(needle))
}

fn sanitize_error_message(message: &str) -> String {
    let lower = message.to_ascii_lowercase();
    if [
        "password",
        "passphrase",
        "secret",
        "token",
        "private_key",
        "authorization",
        "api_key",
        "community",
        "auth_key",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
    {
        return "adapter execution failed; sensitive error details were redacted".into();
    }
    message.chars().take(512).collect()
}

fn safe_error_summary(error: &DeviceDiscoveryError) -> String {
    match error {
        DeviceDiscoveryError::Invalid(message) => sanitize_error_message(message),
        DeviceDiscoveryError::NotFound => "authorization or target not found".into(),
        DeviceDiscoveryError::Disabled => "discovery authorization is disabled".into(),
        DeviceDiscoveryError::AlreadyRunning => {
            "discovery is already running for this Resource".into()
        }
        DeviceDiscoveryError::NotAuthorized => "authorization does not allow this operation".into(),
        DeviceDiscoveryError::VaultUnavailable => "credential vault is unavailable".into(),
        DeviceDiscoveryError::Adapter(error) => sanitize_error_message(&error.message),
        DeviceDiscoveryError::Database(_) => "database operation failed".into(),
    }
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

fn flatten_json(value: &Value) -> BTreeMap<String, Value> {
    fn walk(value: &Value, pointer: &str, output: &mut BTreeMap<String, Value>) {
        match value {
            Value::Object(object) if !object.is_empty() => {
                for (key, child) in object {
                    let escaped = key.replace('~', "~0").replace('/', "~1");
                    walk(child, &format!("{pointer}/{escaped}"), output);
                }
            }
            _ if !pointer.is_empty() => {
                output.insert(pointer.to_owned(), value.clone());
            }
            _ => {}
        }
    }
    let mut output = BTreeMap::new();
    walk(value, "", &mut output);
    output
}

fn remove_json_pointer(mut root: Value, pointer: &str) -> Option<Value> {
    let parts = pointer
        .strip_prefix('/')?
        .split('/')
        .map(|part| part.replace("~1", "/").replace("~0", "~"))
        .collect::<Vec<_>>();
    if parts.is_empty() {
        return None;
    }
    let mut current = &mut root;
    for part in &parts[..parts.len() - 1] {
        let Some(next) = current.as_object_mut()?.get_mut(part) else {
            return Some(root);
        };
        current = next;
    }
    if let Some(parent) = current.as_object_mut() {
        parent.remove(parts.last()?);
        Some(root)
    } else {
        None
    }
}

fn set_json_pointer(mut root: Value, pointer: &str, value: Value) -> Option<Value> {
    let parts = pointer
        .strip_prefix('/')?
        .split('/')
        .map(|part| part.replace("~1", "/").replace("~0", "~"))
        .collect::<Vec<_>>();
    if parts.is_empty() {
        return None;
    }
    let mut current = &mut root;
    for part in &parts[..parts.len() - 1] {
        current = current
            .as_object_mut()?
            .entry(part.clone())
            .or_insert_with(|| Value::Object(Map::new()));
    }
    current
        .as_object_mut()?
        .insert(parts.last()?.clone(), value);
    Some(root)
}

#[cfg(test)]
mod tests {
    use super::{
        MAX_POLL_INTERVAL_SECONDS, discovery_retry_delay, flatten_json, sanitize_observed_data,
        set_json_pointer,
    };
    use crate::adapters::AdapterError;
    use crate::entities::{device_observation, device_snapshot, drift_candidate};
    use chrono::Utc;
    use sea_orm::{
        ColumnTrait, ConnectOptions, ConnectionTrait, Database, DatabaseBackend, EntityTrait,
        QueryFilter, Statement, TransactionTrait,
    };
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn observation_sanitization_removes_secrets_recursively() {
        let value = sanitize_observed_data(json!({
            "interfaces": [{"name":"eth0","mac":"02:00:00:00:00:01","password":"never-store"}],
            "auth": {"token":"never-store-either"},
            "wifi": {"passphrase":"also-secret"},
            "mtu": 1500
        }))
        .unwrap();
        assert!(value.pointer("/interfaces/0/password").is_none());
        assert!(value.pointer("/auth/token").is_none());
        assert!(value.pointer("/wifi/passphrase").is_none());
        assert_eq!(value["interfaces"][0]["mac"], "02:00:00:00:00:01");
    }

    #[test]
    fn drift_diff_uses_json_pointer_paths_and_accept_can_update_nested_state() {
        let desired = json!({"network":{"mtu":1500,"enabled":true}});
        let observed =
            json!({"network":{"mtu":9000,"enabled":true},"facts":{"mac":"02:00:00:00:00:01"}});
        let desired_flat = flatten_json(&desired);
        let observed_flat = flatten_json(&observed);
        assert_eq!(desired_flat["/network/mtu"], 1500);
        assert_ne!(desired_flat["/network/mtu"], observed_flat["/network/mtu"]);
        assert!(!desired_flat.contains_key("/facts/mac"));
        let updated = set_json_pointer(desired, "/network/mtu", json!(9000)).unwrap();
        assert_eq!(updated.pointer("/network/mtu"), Some(&json!(9000)));
        let removed = super::remove_json_pointer(updated, "/network/mtu").unwrap();
        assert!(removed.pointer("/network/mtu").is_none());
    }

    #[test]
    fn discovery_failures_use_persistent_bounded_backoff() {
        assert_eq!(discovery_retry_delay(300, 1, true), 300);
        assert_eq!(discovery_retry_delay(300, 2, true), 600);
        assert_eq!(discovery_retry_delay(300, 3, true), 1_200);
        assert_eq!(
            discovery_retry_delay(300, 20, true),
            i64::from(MAX_POLL_INTERVAL_SECONDS)
        );
        assert_eq!(discovery_retry_delay(300, 1, false), 21_600);
        assert_eq!(discovery_retry_delay(86_400, i32::MAX, true), 86_400);
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn discovery_lease_ownership_rejects_expired_workers() {
        use crate::{entities::discovery_authorization, migration::Migrator};
        use sea_orm_migration::MigratorTrait;

        let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
            .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let mut options = ConnectOptions::new(database_url);
        options
            .max_connections(4)
            .min_connections(1)
            .connect_timeout(std::time::Duration::from_secs(5))
            .sqlx_logging(false);
        let db = Database::connect(options)
            .await
            .expect("connect Discovery lease integration PostgreSQL database");
        Migrator::up(&db, None)
            .await
            .expect("apply Marron migrations");

        let tenant_id = Uuid::new_v4();
        let principal_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        let source_id = Uuid::new_v4();
        let authorization_id = Uuid::new_v4();
        let slug = format!("discovery-lease-{}", Uuid::new_v4().simple());
        for (sql, values) in [
            (
                "INSERT INTO tenants (id,slug,name) VALUES ($1,$2,'Discovery Lease Integration')",
                vec![tenant_id.into(), slug.into()],
            ),
            (
                "INSERT INTO principals (id,tenant_id,kind) VALUES ($1,$2,'user')",
                vec![principal_id.into(), tenant_id.into()],
            ),
            (
                "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','lease-test')",
                vec![resource_id.into(), tenant_id.into()],
            ),
            (
                "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'lease-test','lease-test',$3)",
                vec![source_id.into(), tenant_id.into(), principal_id.into()],
            ),
            (
                "INSERT INTO discovery_authorizations (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,poll_interval_seconds,read_allowed,enabled,created_by_principal_id) VALUES ($1,$2,$3,$4,'lease-test','[]'::jsonb,'[]'::jsonb,300,true,true,$5)",
                vec![
                    authorization_id.into(),
                    tenant_id.into(),
                    source_id.into(),
                    resource_id.into(),
                    principal_id.into(),
                ],
            ),
            (
                "INSERT INTO resource_desired_states (id,tenant_id,resource_id,state,version,updated_by_principal_id) VALUES ($1,$2,$3,$4::jsonb,1,$5)",
                vec![
                    Uuid::new_v4().into(),
                    tenant_id.into(),
                    resource_id.into(),
                    json!({"network":{"mtu":1500}}).to_string().into(),
                    principal_id.into(),
                ],
            ),
        ] {
            db.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                sql,
                values,
            ))
            .await
            .expect("create Discovery lease fixture");
        }

        let authorization = discovery_authorization::Entity::find_by_id(authorization_id)
            .filter(discovery_authorization::Column::TenantId.eq(tenant_id))
            .one(&db)
            .await
            .expect("load Discovery authorization")
            .expect("fixture authorization exists");
        let first_lease = super::claim_authorization(&db, &authorization)
            .await
            .expect("claim initial lease")
            .expect("initial lease is available");
        let persisted = discovery_authorization::Entity::find_by_id(authorization_id)
            .one(&db)
            .await
            .expect("read claimed authorization")
            .expect("authorization remains present");
        assert_eq!(persisted.lease_owner, Some(first_lease.1));
        assert_eq!(persisted.lease_until, Some(first_lease.0));
        assert!(
            super::claim_authorization(&db, &authorization)
                .await
                .expect("second claim query")
                .is_none(),
            "a second worker must not claim a live lease"
        );

        let transaction = db.begin().await.expect("begin first-owner transaction");
        assert!(
            super::lock_owned_authorization_lease(
                &transaction,
                tenant_id,
                authorization_id,
                first_lease.0,
                first_lease.1,
            )
            .await
            .expect("validate first lease owner")
            .is_some()
        );
        transaction
            .rollback()
            .await
            .expect("release first-owner row lock");

        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE discovery_authorizations SET lease_until=now() - interval '1 second' WHERE tenant_id=$1 AND id=$2 AND lease_owner=$3",
            vec![tenant_id.into(), authorization_id.into(), first_lease.1.into()],
        ))
        .await
        .expect("expire first worker lease");
        let refreshed_authorization = discovery_authorization::Entity::find_by_id(authorization_id)
            .one(&db)
            .await
            .expect("reload expired authorization")
            .expect("authorization remains present");
        let second_lease = super::claim_authorization(&db, &refreshed_authorization)
            .await
            .expect("claim expired lease")
            .expect("expired lease can be reclaimed");
        assert_ne!(first_lease.1, second_lease.1);

        // Worker B persists its newest state, snapshot, drift and scheduler
        // result through the same transaction while holding the replacement lease.
        let worker_b = super::persist_successful_observation(
            &db,
            &refreshed_authorization,
            second_lease.0,
            second_lease.1,
            "lease-test",
            json!({"network":{"mtu":9000}}),
        )
        .await
        .expect("current owner can persist a successful result");
        let worker_b_snapshot = worker_b.snapshot.as_ref().expect("successful snapshot");
        assert_eq!(worker_b.drift_count, 1);

        // Delayed Worker A cannot persist either a late successful or failed
        // observation after the newer owner has committed.
        assert!(matches!(
            super::persist_successful_observation(
                &db,
                &authorization,
                first_lease.0,
                first_lease.1,
                "lease-test",
                json!({"network":{"mtu":1500}}),
            )
            .await,
            Err(super::DeviceDiscoveryError::AlreadyRunning)
        ));
        assert!(matches!(
            super::record_failed_observation(
                &db,
                &authorization,
                first_lease.0,
                first_lease.1,
                "lease-test",
                AdapterError::new("late_worker_error", "stale worker failed", false),
            )
            .await,
            Err(super::DeviceDiscoveryError::AlreadyRunning)
        ));

        assert!(
            super::update_next_run(&db, &authorization, first_lease.0, first_lease.1)
                .await
                .is_err(),
            "a stale worker must not update scheduler state after the current worker completes"
        );
        let observations = device_observation::Entity::find()
            .filter(device_observation::Column::AuthorizationId.eq(authorization_id))
            .all(&db)
            .await
            .expect("read observations");
        assert_eq!(
            observations.len(),
            1,
            "stale worker must not insert Observation"
        );
        assert_eq!(observations[0].id, worker_b.observation.id);
        assert_eq!(observations[0].normalized_data["network"]["mtu"], 9000);

        let snapshots = device_snapshot::Entity::find()
            .filter(device_snapshot::Column::ResourceId.eq(resource_id))
            .all(&db)
            .await
            .expect("read snapshots");
        assert_eq!(snapshots.len(), 1, "stale worker must not insert Snapshot");
        assert_eq!(snapshots[0].id, worker_b_snapshot.id);
        assert_eq!(snapshots[0].normalized_data["network"]["mtu"], 9000);

        let drift = drift_candidate::Entity::find()
            .filter(drift_candidate::Column::ResourceId.eq(resource_id))
            .all(&db)
            .await
            .expect("read drift candidates");
        assert_eq!(drift.len(), 1, "stale worker must not overwrite Drift");
        assert_eq!(drift[0].observation_id, worker_b.observation.id);
        assert_eq!(drift[0].snapshot_id, worker_b_snapshot.id);
        assert_eq!(drift[0].desired_value, Some(json!(1500)));
        assert_eq!(drift[0].observed_value, Some(json!(9000)));

        let released = discovery_authorization::Entity::find_by_id(authorization_id)
            .one(&db)
            .await
            .expect("read scheduler state after stale worker attempts")
            .expect("authorization remains present");
        assert_eq!(released.lease_until, None);
        assert_eq!(released.lease_owner, None);
        assert_eq!(released.consecutive_failures, 0);
        assert_eq!(released.last_error_code, None);
        assert!(released.next_run_at > Utc::now());
    }
}
