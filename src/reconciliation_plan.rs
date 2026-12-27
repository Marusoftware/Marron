//! Typed, fail-closed mapping from a validated MTU Reconciliation to one
//! single-Resource Linux Native Operations Plan.

use std::{collections::BTreeMap, fmt};

use chrono::{Duration, Utc};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseBackend, DatabaseConnection, DatabaseTransaction, DbErr,
    EntityTrait, FromQueryResult, QueryFilter, QueryOrder, QuerySelect, Statement,
    TransactionTrait,
};
use serde::Serialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    adapters::AdapterRegistry,
    auth,
    device_discovery::{self, DeviceDiscoveryError},
    entities::{
        device_observation, device_snapshot, discovery_authorization, resource_desired_state,
        resource_reconciliation,
    },
    network::{self, NetworkError},
    operations::{self, CreatePlan, OperationsError, PlanDetails},
    reconciliation::{
        self, ReconciliationError, ReconciliationLinks, ReconciliationState,
        ReconciliationTransitionCommand,
    },
    vault::CredentialVault,
};

const SUPPORTED_DRIFT_PATH: &str = "/network/mtu";
const OBSERVATION_MAX_AGE_SECONDS: i64 = 5 * 60;
const MIN_MTU: u64 = 576;
const MAX_MTU: u64 = 65_535;
const ADAPTER_ID: &str = "linux-native";
const OPERATION_ID: &str = "configure-interface";

#[derive(Debug)]
pub enum ReconciliationPlanError {
    Invalid(String),
    NotFound,
    PermissionDenied,
    Unsupported(String),
    Conflict(String),
    Database(DbErr),
}

impl fmt::Display for ReconciliationPlanError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) | Self::Unsupported(message) | Self::Conflict(message) => {
                formatter.write_str(message)
            }
            Self::NotFound => {
                formatter.write_str("Reconciliation or bound Interface was not found")
            }
            Self::PermissionDenied => {
                formatter.write_str("permission denied for Reconciliation Plan creation")
            }
            Self::Database(_) => {
                formatter.write_str("Reconciliation Plan database operation failed")
            }
        }
    }
}

impl std::error::Error for ReconciliationPlanError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(error) => Some(error),
            _ => None,
        }
    }
}

impl From<DbErr> for ReconciliationPlanError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(deny_unknown_fields)]
struct ReconciliationPlanBinding {
    reconciliation_id: Uuid,
    reconciliation_revision: i64,
    desired_state_id: Uuid,
    desired_state_version: i64,
    desired_state_digest: String,
    source_drift_id: Uuid,
    source_path: String,
    source_desired_value: Value,
    source_observed_value: Value,
    source_observation_id: Uuid,
    source_snapshot_id: Uuid,
    source_observation_json_pointer: String,
    current_observation_id: Uuid,
    current_snapshot_id: Uuid,
    current_observation_json_pointer: String,
    authorization_id: Uuid,
    authorization_fingerprint: String,
    authorization_revision: chrono::DateTime<Utc>,
    interface_id: Uuid,
    interface_name: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(deny_unknown_fields)]
struct LinuxMtuDesiredState {
    action: &'static str,
    interface: String,
    mtu: u64,
}

struct InterfaceMtuEvidence {
    mtu: u64,
    pointer: String,
}

#[derive(FromQueryResult)]
struct InterfaceIdentityRow {
    id: Uuid,
    resource_id: Uuid,
    name: String,
}

/// Create or return the one typed Operations Plan for a pending Reconciliation.
/// Plan insertion, both lifecycle transitions, and the Plan link share one
/// PostgreSQL transaction. This function never previews, approves, or applies.
#[allow(clippy::too_many_arguments)]
pub async fn create_typed_mtu_plan(
    db: &DatabaseConnection,
    adapters: &AdapterRegistry,
    vault: Option<&CredentialVault>,
    tenant_id: Uuid,
    principal_id: Uuid,
    principal_kind: &str,
    is_system_admin: bool,
    reconciliation_id: Uuid,
) -> Result<PlanDetails, ReconciliationPlanError> {
    let current = reconciliation::get(db, tenant_id, reconciliation_id)
        .await
        .map_err(map_reconciliation_error)?;
    if !auth::authorize_principal(
        db,
        tenant_id,
        principal_id,
        principal_kind,
        is_system_admin,
        "operations:plan",
        Some(current.resource_id),
    )
    .await?
    {
        return Err(ReconciliationPlanError::PermissionDenied);
    }
    if !auth::authorize_principal(
        db,
        tenant_id,
        principal_id,
        principal_kind,
        is_system_admin,
        "discovery:read",
        Some(current.resource_id),
    )
    .await?
    {
        return Err(ReconciliationPlanError::PermissionDenied);
    }
    if let Some(plan_id) = current.plan_id {
        return operations::get_plan(db, tenant_id, plan_id)
            .await
            .map_err(map_operations_error);
    }
    if current.status != ReconciliationState::Pending.as_str() {
        return Err(ReconciliationPlanError::Conflict(
            "only a pending Reconciliation without an Operation Plan can be mapped".into(),
        ));
    }

    let is_mtu_path = current.source_path == SUPPORTED_DRIFT_PATH;
    let address_cidr = if is_mtu_path {
        None
    } else {
        Some(
            crate::interface_address::cidr_from_desired_state_path(&current.source_path)
                .ok_or_else(|| {
                    ReconciliationPlanError::Unsupported(
                        "Drift path is outside the supported interface MTU and IP address contract"
                            .into(),
                    )
                })?,
        )
    };
    let (desired_mtu, source_observed_mtu, address_action, source_observed_address_state) =
        if is_mtu_path {
            let Some(desired) = bounded_mtu(&current.desired_value) else {
                return Err(terminal_rejection(
                    db,
                    TerminalRejectionContext {
                        tenant_id,
                        principal_id,
                        current: &current,
                        next_state: ReconciliationState::Unsupported,
                        reason_code: "invalid_desired_mtu",
                        reason: "The captured Desired MTU is missing, malformed, or outside 576..65535.",
                    },
                    ReconciliationPlanError::Unsupported("Desired MTU must be between 576 and 65535".into()),
                )
                .await?);
            };
            let Some(observed) = bounded_mtu(&current.observed_value) else {
                return Err(terminal_rejection(
                    db,
                    TerminalRejectionContext {
                        tenant_id,
                        principal_id,
                        current: &current,
                        next_state: ReconciliationState::Unsupported,
                        reason_code: "invalid_source_observed_mtu",
                        reason: "The captured Observed MTU is missing, malformed, or outside 576..65535.",
                    },
                    ReconciliationPlanError::Unsupported("Observed MTU must be between 576 and 65535".into()),
                )
                .await?);
            };
            if desired == observed {
                return Err(terminal_rejection(
                    db,
                    TerminalRejectionContext {
                        tenant_id,
                        principal_id,
                        current: &current,
                        next_state: ReconciliationState::Conflict,
                        reason_code: "mtu_drift_no_longer_exists",
                        reason: "Captured Desired and Observed MTU values are equal.",
                    },
                    ReconciliationPlanError::Conflict("captured MTU Drift no longer exists".into()),
                )
                .await?);
            }
            (Some(desired), Some(observed), None, None)
        } else {
            let desired =
                crate::interface_address::AddressDesiredState::from_value(&current.desired_value);
            let observed =
                crate::interface_address::AddressObservedState::from_value(&current.observed_value);
            let action = match (desired, observed) {
                (Some(crate::interface_address::AddressDesiredState::Static), Some(crate::interface_address::AddressObservedState::Absent)) => "add_address",
                (Some(crate::interface_address::AddressDesiredState::Absent), Some(crate::interface_address::AddressObservedState::Static)) => "remove_address",
                (Some(_), Some(crate::interface_address::AddressObservedState::Dynamic | crate::interface_address::AddressObservedState::Ambiguous | crate::interface_address::AddressObservedState::Unmanaged)) => {
                    return Err(ReconciliationPlanError::Unsupported(
                        "dynamic, ambiguous, or unmanaged IPAM address state cannot be mutated".into(),
                    ));
                }
                (Some(_), Some(_)) => {
                    return Err(ReconciliationPlanError::Conflict(
                        "captured IP address Drift no longer represents a supported add or remove change".into(),
                    ));
                }
                _ => return Err(ReconciliationPlanError::Unsupported(
                    "Desired IP address state must be static or absent and Observed state must be static, absent, dynamic, ambiguous, or unmanaged".into(),
                )),
            };
            (None, None, Some(action), observed)
        };

    let source_observation = device_observation::Entity::find_by_id(current.source_observation_id)
        .filter(device_observation::Column::TenantId.eq(tenant_id))
        .filter(device_observation::Column::ResourceId.eq(current.resource_id))
        .one(db)
        .await?
        .ok_or(ReconciliationPlanError::NotFound)?;
    let source_snapshot = device_snapshot::Entity::find_by_id(current.source_snapshot_id)
        .filter(device_snapshot::Column::TenantId.eq(tenant_id))
        .filter(device_snapshot::Column::ResourceId.eq(current.resource_id))
        .one(db)
        .await?
        .ok_or(ReconciliationPlanError::NotFound)?;
    if !source_observation.success
        || source_observation.adapter_id != ADAPTER_ID
        || source_observation.authorization_id != current.discovery_authorization_id
        || source_snapshot.observation_id != source_observation.id
        || source_snapshot.normalized_data != source_observation.normalized_data
        || source_observation
            .normalized_data
            .pointer(&current.source_path)
            != Some(&current.observed_value)
    {
        mark_terminal(
            db,
            tenant_id,
            principal_id,
            &current,
            ReconciliationState::Superseded,
            "source_observation_mismatch",
            "The immutable source Observation / Snapshot no longer matches the captured Drift evidence.",
        )
        .await?;
        return Err(ReconciliationPlanError::Conflict(
            "the captured source Observation / Snapshot is inconsistent with the Reconciliation"
                .into(),
        ));
    }

    let source_authorization =
        discovery_authorization::Entity::find_by_id(current.discovery_authorization_id)
            .filter(discovery_authorization::Column::TenantId.eq(tenant_id))
            .filter(discovery_authorization::Column::ResourceId.eq(current.resource_id))
            .one(db)
            .await?
            .ok_or(ReconciliationPlanError::NotFound)?;
    if let Err(error) = validate_authorization(&current, &source_authorization) {
        return Err(
            terminal_rejection(
            db,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Conflict,
                reason_code: "authorization_not_usable",
                reason: "The captured Discovery Authorization is disabled, revoked, read-only, or bound to another Resource or Adapter.",
            },
            error,
        )
            .await?,
        );
    }
    let authorization_fingerprint =
        reconciliation::authorization_fingerprint(&source_authorization)
            .map_err(map_reconciliation_error)?;
    if authorization_fingerprint != current.authorization_fingerprint {
        mark_terminal(
            db,
            tenant_id,
            principal_id,
            &current,
            ReconciliationState::Conflict,
            "authorization_changed",
            "Discovery Authorization changed after the source Drift was accepted.",
        )
        .await?;
        return Err(ReconciliationPlanError::Conflict(
            "Discovery Authorization changed after the source Drift was accepted".into(),
        ));
    }

    let desired = resource_desired_state::Entity::find_by_id(current.desired_state_id)
        .filter(resource_desired_state::Column::TenantId.eq(tenant_id))
        .filter(resource_desired_state::Column::ResourceId.eq(current.resource_id))
        .one(db)
        .await?
        .ok_or(ReconciliationPlanError::NotFound)?;
    if let Err(error) = validate_desired_state(&current, &desired) {
        return Err(terminal_rejection(
            db,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Conflict,
                reason_code: "desired_state_changed",
                reason: "Desired State version, digest, or captured path value changed after intake.",
            },
            error,
        )
        .await?);
    }

    let (interface_id, interface_name) = match resolve_authorized_interface(
        db,
        tenant_id,
        current.resource_id,
        &source_authorization,
    )
    .await
    {
        Ok(mapping) => mapping,
        Err(error @ ReconciliationPlanError::Unsupported(_)) => {
            return Err(terminal_rejection(
            db,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Unsupported,
                reason_code: "unsupported_inventory_interface_mapping",
                reason: "The Authorization interface name does not map to one Inventory Interface.",
            },
            error,
        )
            .await?);
        }
        Err(error @ ReconciliationPlanError::Conflict(_)) => {
            return Err(terminal_rejection(
            db,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Conflict,
                reason_code: "ambiguous_inventory_interface_mapping",
                reason: "The Authorization interface mapping conflicts with Inventory identity.",
            },
            error,
        )
            .await?);
        }
        Err(error) => return Err(error),
    };
    let address_assignment = if let Some(cidr) = address_cidr.as_deref() {
        let (observed_state, pointer) = crate::interface_address::resolve_interface_address_state(
            &source_observation.normalized_data,
            &interface_name,
            cidr,
        )
        .map_err(|message| ReconciliationPlanError::Unsupported(message.into()))?;
        if Some(observed_state) != source_observed_address_state {
            return Err(ReconciliationPlanError::Conflict(
                "the source Observation address state differs from the captured Drift".into(),
            ));
        }
        let assignment = crate::interface_address::resolve_managed_ipam_assignment(
            db,
            tenant_id,
            current.resource_id,
            interface_id,
            cidr,
        )
        .await
        .map_err(|message| ReconciliationPlanError::Unsupported(message.into()))?;
        if assignment.cidr != cidr {
            return Err(ReconciliationPlanError::Conflict(
                "the IPAM assignment Prefix differs from the Desired State CIDR".into(),
            ));
        }
        if address_action == Some("remove_address") {
            let target_ip = cidr
                .split_once('/')
                .and_then(|(host, _)| host.parse::<std::net::IpAddr>().ok());
            let management_ip = ["management_address", "management_ip", "ssh_host"]
                .iter()
                .filter_map(|field| {
                    source_authorization
                        .target
                        .get(*field)
                        .and_then(Value::as_str)
                })
                .filter_map(|value| value.parse::<std::net::IpAddr>().ok())
                .find(|value| Some(*value) == target_ip);
            if management_ip.is_some() {
                return Err(ReconciliationPlanError::Conflict(
                    "the selected address is explicitly configured as a management endpoint and cannot be removed".into(),
                ));
            }
            let interface_records = crate::interface_address::observed_interface_address_records(
                &source_observation.normalized_data,
                &interface_name,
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
                return Err(ReconciliationPlanError::Conflict(
                    "removing this IPv4 primary would also remove secondary addresses in the same subnet".into(),
                ));
            }
        }
        Some((assignment, pointer))
    } else {
        let evidence = resolve_interface_mtu(&source_observation.normalized_data, &interface_name)
            .map_err(ReconciliationPlanError::Unsupported)?;
        if Some(evidence.mtu) != source_observed_mtu
            || source_observation
                .normalized_data
                .pointer(SUPPORTED_DRIFT_PATH)
                != Some(&json!(evidence.mtu))
        {
            mark_terminal(
                db,
                tenant_id,
                principal_id,
                &current,
                ReconciliationState::Superseded,
                "source_interface_pointer_mismatch",
                "The captured logical MTU Drift does not match the authorized Interface's immutable normalized field.",
            )
            .await?;
            return Err(ReconciliationPlanError::Conflict(
                "the source MTU Drift does not match the authorized Interface's normalized Observation field".into(),
            ));
        }
        None
    };
    let source_evidence_pointer = if let Some((_, pointer)) = address_assignment.as_ref() {
        pointer.clone()
    } else {
        resolve_interface_mtu(&source_observation.normalized_data, &interface_name)
            .map_err(ReconciliationPlanError::Unsupported)?
            .pointer
    };

    let latest = latest_observation(db, tenant_id, current.resource_id).await?;
    let fresh = latest.as_ref().is_some_and(|observation| {
        observation_is_fresh(observation)
            && observation.success
            && observation.authorization_id == source_authorization.id
            && observation.adapter_id == ADAPTER_ID
    });
    let current_observation_id = if fresh {
        latest.expect("fresh predicate requires an Observation").id
    } else {
        let run = match device_discovery::run_authorization(
            db,
            tenant_id,
            source_authorization.id,
            adapters,
            vault,
        )
        .await
        {
            Ok(run) => run,
            Err(error) => {
                let (state, code, message) = match &error {
                    DeviceDiscoveryError::Disabled | DeviceDiscoveryError::NotAuthorized => (
                        ReconciliationState::Conflict,
                        "discovery_authorization_not_usable",
                        "The Discovery Authorization cannot perform the required fresh read.",
                    ),
                    DeviceDiscoveryError::AlreadyRunning => (
                        ReconciliationState::Conflict,
                        "discovery_already_running",
                        "A Discovery run already holds the Authorization lease.",
                    ),
                    _ => (
                        ReconciliationState::Failed,
                        "fresh_discovery_failed",
                        "A fresh authorized Discovery could not produce current source evidence.",
                    ),
                };
                let mapped = map_discovery_error(error);
                return Err(terminal_rejection(
                    db,
                    TerminalRejectionContext {
                        tenant_id,
                        principal_id,
                        current: &current,
                        next_state: state,
                        reason_code: code,
                        reason: message,
                    },
                    mapped,
                )
                .await?);
            }
        };
        if !run.observation.success {
            let error = ReconciliationPlanError::Conflict(
                "fresh authorized Discovery did not produce a successful Observation".into(),
            );
            return Err(terminal_rejection(
                db,
                TerminalRejectionContext {
                    tenant_id,
                    principal_id,
                    current: &current,
                    next_state: ReconciliationState::Failed,
                    reason_code: "fresh_discovery_observation_failed",
                    reason: "Fresh Discovery returned an unsuccessful Observation.",
                },
                error,
            )
            .await?);
        }
        run.observation.id
    };

    let current_observation = device_observation::Entity::find_by_id(current_observation_id)
        .filter(device_observation::Column::TenantId.eq(tenant_id))
        .filter(device_observation::Column::ResourceId.eq(current.resource_id))
        .one(db)
        .await?
        .ok_or(ReconciliationPlanError::NotFound)?;
    if !current_observation.success
        || current_observation.authorization_id != source_authorization.id
        || current_observation.adapter_id != ADAPTER_ID
        || !observation_is_fresh(&current_observation)
    {
        let error = ReconciliationPlanError::Conflict(
            "Plan mapping requires a successful Observation no older than five minutes from the current Authorization".into(),
        );
        return Err(
            terminal_rejection(
            db,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Conflict,
                reason_code: "current_observation_not_usable",
                reason: "The selected Observation is stale, unsuccessful, or belongs to a different Authorization or Adapter.",
            },
            error,
        )
            .await?,
        );
    }
    let current_snapshot = device_snapshot::Entity::find()
        .filter(device_snapshot::Column::TenantId.eq(tenant_id))
        .filter(device_snapshot::Column::ResourceId.eq(current.resource_id))
        .filter(device_snapshot::Column::ObservationId.eq(current_observation.id))
        .one(db)
        .await?
        .ok_or(ReconciliationPlanError::NotFound)?;
    if current_snapshot.normalized_data != current_observation.normalized_data {
        let error = ReconciliationPlanError::Conflict(
            "current Snapshot does not match its immutable Observation".into(),
        );
        return Err(terminal_rejection(
            db,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Conflict,
                reason_code: "current_snapshot_mismatch",
                reason: "The current Snapshot does not match its immutable Observation.",
            },
            error,
        )
        .await?);
    }

    let current_evidence_pointer = if let Some(cidr) = address_cidr.as_deref() {
        let (observed_state, pointer) = crate::interface_address::resolve_interface_address_state(
            &current_observation.normalized_data,
            &interface_name,
            cidr,
        )
        .map_err(|message| ReconciliationPlanError::Unsupported(message.into()))?;
        if Some(observed_state) != source_observed_address_state
            || current_observation
                .normalized_data
                .pointer(&current.source_path)
                != Some(&current.observed_value)
        {
            mark_terminal(
                db,
                tenant_id,
                principal_id,
                &current,
                ReconciliationState::Superseded,
                "source_address_superseded",
                "A fresh authorized Observation reports a different IP address state from the immutable Drift source.",
            )
            .await?;
            return Err(ReconciliationPlanError::Conflict(
                "a fresh authorized Observation superseded the captured IP address state".into(),
            ));
        }
        pointer
    } else {
        let evidence = resolve_interface_mtu(&current_observation.normalized_data, &interface_name)
            .map_err(ReconciliationPlanError::Unsupported)?;
        if Some(evidence.mtu) != source_observed_mtu
            || current_observation
                .normalized_data
                .pointer(SUPPORTED_DRIFT_PATH)
                != Some(&json!(evidence.mtu))
        {
            mark_terminal(
                db,
                tenant_id,
                principal_id,
                &current,
                ReconciliationState::Superseded,
                "source_mtu_superseded",
                "A fresh authorized Observation reports a different MTU from the immutable Drift source.",
            )
            .await?;
            return Err(ReconciliationPlanError::Conflict(
                "a fresh authorized Observation superseded the captured Drift MTU".into(),
            ));
        }
        evidence.pointer
    };

    let next_revision = current.revision.checked_add(2).ok_or_else(|| {
        ReconciliationPlanError::Invalid("Reconciliation revision overflow".into())
    })?;
    let binding = ReconciliationPlanBinding {
        reconciliation_id: current.id,
        reconciliation_revision: next_revision,
        desired_state_id: current.desired_state_id,
        desired_state_version: current.desired_state_version,
        desired_state_digest: current.desired_state_digest.clone(),
        source_drift_id: current.drift_candidate_id,
        source_path: current.source_path.clone(),
        source_desired_value: current.desired_value.clone(),
        source_observed_value: current.observed_value.clone(),
        source_observation_id: current.source_observation_id,
        source_snapshot_id: current.source_snapshot_id,
        source_observation_json_pointer: source_evidence_pointer,
        current_observation_id: current_observation.id,
        current_snapshot_id: current_snapshot.id,
        current_observation_json_pointer: current_evidence_pointer,
        authorization_id: source_authorization.id,
        authorization_fingerprint: authorization_fingerprint.clone(),
        authorization_revision: source_authorization.updated_at,
        interface_id,
        interface_name: interface_name.clone(),
    };
    let desired_state = if let Some(cidr) = address_cidr.as_deref() {
        let assignment = &address_assignment
            .as_ref()
            .expect("address assignment is required")
            .0;
        let mut target = serde_json::Map::new();
        target.insert(
            "action".into(),
            json!(address_action.expect("address action is required")),
        );
        target.insert("interface".into(), json!(interface_name));
        target.insert("address".into(), json!(cidr));
        if address_action == Some("add_address") {
            target.insert("scope".into(), json!(assignment.linux_scope));
        }
        Value::Object(target)
    } else {
        serde_json::to_value(LinuxMtuDesiredState {
            action: "set_mtu",
            interface: interface_name.clone(),
            mtu: desired_mtu.expect("MTU Desired State was validated"),
        })
        .map_err(|_| {
            ReconciliationPlanError::Invalid("could not serialize typed MTU Plan".into())
        })?
    };
    let binding_value = serde_json::to_value(&binding).map_err(|_| {
        ReconciliationPlanError::Invalid("could not serialize Reconciliation provenance".into())
    })?;

    let transaction = db.begin().await?;
    // Match the Operations locking order before acquiring Desired State and
    // Authorization row locks. This avoids holding an Authorization lock
    // while waiting for an Operations caller that already owns the Resource.
    let resource_lock = transaction
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM resources WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
            vec![tenant_id.into(), current.resource_id.into()],
        ))
        .await?;
    if resource_lock.is_none() {
        return Err(ReconciliationPlanError::NotFound);
    }
    let locked = resource_reconciliation::Entity::find_by_id(current.id)
        .filter(resource_reconciliation::Column::TenantId.eq(tenant_id))
        .lock_exclusive()
        .one(&transaction)
        .await?
        .ok_or(ReconciliationPlanError::NotFound)?;
    if let Some(existing_plan_id) = locked.plan_id {
        transaction.rollback().await?;
        return operations::get_plan(db, tenant_id, existing_plan_id)
            .await
            .map_err(map_operations_error);
    }
    if locked.revision != current.revision || locked.status != ReconciliationState::Pending.as_str()
    {
        return Err(ReconciliationPlanError::Conflict(
            "Reconciliation changed while its typed Plan was being generated".into(),
        ));
    }

    let locked_desired = resource_desired_state::Entity::find_by_id(current.desired_state_id)
        .filter(resource_desired_state::Column::TenantId.eq(tenant_id))
        .filter(resource_desired_state::Column::ResourceId.eq(current.resource_id))
        .lock_exclusive()
        .one(&transaction)
        .await?;
    let Some(locked_desired) = locked_desired else {
        let error = ReconciliationPlanError::Conflict(
            "the captured Desired State record no longer exists".into(),
        );
        return Err(terminal_rejection_in_transaction(
            transaction,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Conflict,
                reason_code: "desired_state_missing_at_commit",
                reason: "The captured Desired State row disappeared before Plan creation.",
            },
            error,
        )
        .await?);
    };
    if let Err(error) = validate_desired_state(&current, &locked_desired) {
        return Err(terminal_rejection_in_transaction(
            transaction,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Conflict,
                reason_code: "desired_state_changed_at_commit",
                reason: "Desired State changed while the typed Plan was being generated.",
            },
            error,
        )
        .await?);
    }

    let locked_authorization =
        discovery_authorization::Entity::find_by_id(current.discovery_authorization_id)
            .filter(discovery_authorization::Column::TenantId.eq(tenant_id))
            .filter(discovery_authorization::Column::ResourceId.eq(current.resource_id))
            .lock_exclusive()
            .one(&transaction)
            .await?;
    let Some(locked_authorization) = locked_authorization else {
        let error = ReconciliationPlanError::Conflict(
            "the source Discovery Authorization no longer exists".into(),
        );
        return Err(terminal_rejection_in_transaction(
            transaction,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Conflict,
                reason_code: "authorization_missing_at_commit",
                reason: "The captured Discovery Authorization disappeared before Plan creation.",
            },
            error,
        )
        .await?);
    };
    if let Err(error) = validate_authorization(&current, &locked_authorization) {
        return Err(terminal_rejection_in_transaction(
            transaction,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Conflict,
                reason_code: "authorization_changed_at_commit",
                reason: "The Discovery Authorization changed while the typed Plan was being generated.",
            },
            error,
        )
        .await?);
    }
    if locked_authorization
        .lease_until
        .is_some_and(|lease_until| lease_until > Utc::now())
    {
        let error = ReconciliationPlanError::Conflict(
            "Discovery is running under the current Authorization. Retry Plan mapping after it finishes.".into(),
        );
        return Err(terminal_rejection_in_transaction(
            transaction,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Conflict,
                reason_code: "discovery_lease_active_at_commit",
                reason: "A Discovery worker still holds the Authorization lease.",
            },
            error,
        )
        .await?);
    }
    let locked_fingerprint = reconciliation::authorization_fingerprint(&locked_authorization)
        .map_err(map_reconciliation_error)?;
    if locked_fingerprint != authorization_fingerprint {
        let error = ReconciliationPlanError::Conflict(
            "Discovery Authorization changed while the typed Plan was being generated".into(),
        );
        return Err(terminal_rejection_in_transaction(
            transaction,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Conflict,
                reason_code: "authorization_fingerprint_changed_at_commit",
                reason: "The Authorization fingerprint changed while the typed Plan was being generated.",
            },
            error,
        )
        .await?);
    }

    let latest_locked = latest_observation(&transaction, tenant_id, current.resource_id).await?;
    if latest_locked.as_ref().map(|observation| observation.id) != Some(current_observation.id) {
        let error = ReconciliationPlanError::Conflict(
            "a newer Observation arrived while the typed Plan was being generated".into(),
        );
        return Err(terminal_rejection_in_transaction(
            transaction,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Superseded,
                reason_code: "observation_changed_at_commit",
                reason: "A newer Observation arrived while the typed Plan was being generated.",
            },
            error,
        )
        .await?);
    }
    let interface_lock = transaction
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM interfaces WHERE tenant_id = $1 AND id = $2 AND resource_id = $3 FOR UPDATE",
            vec![tenant_id.into(), interface_id.into(), current.resource_id.into()],
        ))
        .await?;
    if interface_lock.is_none() {
        let error = ReconciliationPlanError::Unsupported(
            "the authorized Interface is no longer present on this Resource".into(),
        );
        return Err(terminal_rejection_in_transaction(
            transaction,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Unsupported,
                reason_code: "interface_missing_at_commit",
                reason: "The bound Inventory Interface no longer exists on the Resource.",
            },
            error,
        )
        .await?);
    }
    let locked_interface = network::get_interface(&transaction, tenant_id, interface_id)
        .await
        .map_err(map_network_error)?
        .ok_or(ReconciliationPlanError::NotFound)?;
    if locked_interface.resource_id != current.resource_id
        || locked_interface.name != interface_name
    {
        let error = ReconciliationPlanError::Conflict(
            "the stable Interface identity or name changed during Plan mapping".into(),
        );
        return Err(terminal_rejection_in_transaction(
            transaction,
            TerminalRejectionContext {
                tenant_id,
                principal_id,
                current: &current,
                next_state: ReconciliationState::Conflict,
                reason_code: "interface_identity_changed_at_commit",
                reason: "The Inventory Interface identity changed while the typed Plan was being generated.",
            },
            error,
        )
        .await?);
    }

    if !auth::authorize_principal(
        &transaction,
        tenant_id,
        principal_id,
        principal_kind,
        is_system_admin,
        "operations:plan",
        Some(current.resource_id),
    )
    .await?
    {
        return Err(ReconciliationPlanError::PermissionDenied);
    }
    if current_observation.id != current.source_observation_id
        && !auth::authorize_principal(
            &transaction,
            tenant_id,
            principal_id,
            principal_kind,
            is_system_admin,
            "discovery:read",
            Some(current.resource_id),
        )
        .await?
    {
        return Err(ReconciliationPlanError::PermissionDenied);
    }

    let mut authorization_ids = BTreeMap::new();
    authorization_ids.insert(current.resource_id, locked_authorization.id);
    let plan_id = operations::create_plan_in(
        &transaction,
        tenant_id,
        principal_id,
        CreatePlan {
            title: format!(
                "Set MTU on {interface_name} for Resource {}",
                current.resource_id
            ),
            operation: OPERATION_ID.into(),
            adapter_id: ADAPTER_ID.into(),
            resource_ids: vec![current.resource_id],
            authorization_ids,
            desired_state,
        },
        Some((current.id, binding_value)),
    )
    .await
    .map_err(map_operations_error)?;

    reconciliation::transition_in(
        &transaction,
        ReconciliationTransitionCommand {
            tenant_id,
            reconciliation_id: current.id,
            expected_state: ReconciliationState::Pending,
            expected_revision: current.revision,
            next_state: ReconciliationState::Processing,
            actor_principal_id: principal_id,
            metadata: json!({"stage":"typed_mtu_plan_mapping_started"}),
            links: ReconciliationLinks::default(),
        },
    )
    .await
    .map_err(map_reconciliation_error)?;
    reconciliation::transition_in(
        &transaction,
        ReconciliationTransitionCommand {
            tenant_id,
            reconciliation_id: current.id,
            expected_state: ReconciliationState::Processing,
            expected_revision: current.revision + 1,
            next_state: ReconciliationState::PlanReady,
            actor_principal_id: principal_id,
            metadata: json!({
                "stage":"typed_mtu_plan_created",
                "plan_id":plan_id,
                "mapping":binding,
            }),
            links: ReconciliationLinks {
                plan: Some((plan_id, None)),
                ..ReconciliationLinks::default()
            },
        },
    )
    .await
    .map_err(map_reconciliation_error)?;
    transaction.commit().await?;

    operations::get_plan(db, tenant_id, plan_id)
        .await
        .map_err(map_operations_error)
}

fn validate_authorization(
    reconciliation: &resource_reconciliation::Model,
    authorization: &discovery_authorization::Model,
) -> Result<(), ReconciliationPlanError> {
    if !authorization.enabled
        || !authorization.read_allowed
        || !authorization.config_change_allowed
        || authorization.resource_id != reconciliation.resource_id
        || authorization.adapter_id != ADAPTER_ID
    {
        return Err(ReconciliationPlanError::Conflict(
            "the current Authorization must enable Linux Native reads and configuration changes for this Resource".into(),
        ));
    }
    Ok(())
}

fn validate_desired_state(
    reconciliation: &resource_reconciliation::Model,
    desired: &resource_desired_state::Model,
) -> Result<(), ReconciliationPlanError> {
    let digest = reconciliation::digest_json(&desired.state).map_err(map_reconciliation_error)?;
    if desired.id != reconciliation.desired_state_id
        || desired.version != reconciliation.desired_state_version
        || digest != reconciliation.desired_state_digest
        || desired.state.pointer(&reconciliation.source_path) != Some(&reconciliation.desired_value)
    {
        return Err(ReconciliationPlanError::Conflict(
            "Desired State changed after the Drift plan request was accepted".into(),
        ));
    }
    Ok(())
}

async fn resolve_authorized_interface(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
    authorization: &discovery_authorization::Model,
) -> Result<(Uuid, String), ReconciliationPlanError> {
    let interface_name = authorization
        .target
        .get("interface")
        .and_then(Value::as_str)
        .filter(|name| valid_linux_interface_name(name))
        .ok_or_else(|| {
            ReconciliationPlanError::Unsupported(
                "Linux MTU mapping requires a valid interface name in the Authorization target"
                    .into(),
            )
        })?
        .to_owned();
    if authorization.target.get("tenant_id") != Some(&json!(tenant_id))
        || authorization.target.get("resource_id") != Some(&json!(resource_id))
    {
        return Err(ReconciliationPlanError::Conflict(
            "Authorization target is not bound to the expected Tenant and Resource".into(),
        ));
    }
    let rows = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id, resource_id, name FROM interfaces \
             WHERE tenant_id = $1 AND resource_id = $2 AND name = $3 \
             ORDER BY id LIMIT 2",
            vec![
                tenant_id.into(),
                resource_id.into(),
                interface_name.clone().into(),
            ],
        ))
        .await?;
    let matches = rows
        .iter()
        .map(|row| InterfaceIdentityRow::from_query_result(row, ""))
        .collect::<Result<Vec<_>, _>>()?;
    let [interface] = matches.as_slice() else {
        return Err(if matches.is_empty() {
            ReconciliationPlanError::Unsupported(
                "the Authorization interface name does not resolve to an Inventory Interface on this Resource".into(),
            )
        } else {
            ReconciliationPlanError::Conflict(
                "the Authorization interface name resolves ambiguously in Inventory".into(),
            )
        });
    };
    if interface.resource_id != resource_id || interface.name != interface_name {
        return Err(ReconciliationPlanError::Conflict(
            "the Inventory Interface does not match the Authorization Resource and name".into(),
        ));
    }
    Ok((interface.id, interface_name))
}

async fn latest_observation(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
) -> Result<Option<device_observation::Model>, DbErr> {
    device_observation::Entity::find()
        .filter(device_observation::Column::TenantId.eq(tenant_id))
        .filter(device_observation::Column::ResourceId.eq(resource_id))
        .order_by_desc(device_observation::Column::ObservedAt)
        .order_by_desc(device_observation::Column::ReceivedAt)
        .order_by_desc(device_observation::Column::Id)
        .one(db)
        .await
}

fn observation_is_fresh(observation: &device_observation::Model) -> bool {
    let now = Utc::now();
    observation.observed_at <= now + Duration::seconds(5)
        && observation.observed_at >= now - Duration::seconds(OBSERVATION_MAX_AGE_SECONDS)
}

fn resolve_interface_mtu(
    normalized_observation: &Value,
    interface_name: &str,
) -> Result<InterfaceMtuEvidence, String> {
    let interfaces = normalized_observation
        .get("interfaces")
        .and_then(Value::as_array)
        .ok_or_else(|| "normalized Observation has no interfaces array".to_owned())?;
    let matching = interfaces
        .iter()
        .enumerate()
        .filter(|(_, item)| item.get("name").and_then(Value::as_str) == Some(interface_name))
        .collect::<Vec<_>>();
    let [(index, interface)] = matching.as_slice() else {
        return Err(if matching.is_empty() {
            "the authorized interface is missing from normalized Observation evidence".into()
        } else {
            "the authorized interface name is ambiguous in normalized Observation evidence".into()
        });
    };
    let mtu_value = interface
        .get("mtu")
        .ok_or_else(|| "the authorized interface Observation has no MTU field".to_owned())?;
    let mtu = bounded_mtu(mtu_value).ok_or_else(|| {
        "the authorized interface MTU is not an integer in the supported range".to_owned()
    })?;
    Ok(InterfaceMtuEvidence {
        mtu,
        pointer: format!("/interfaces/{index}/mtu"),
    })
}

fn bounded_mtu(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .filter(|mtu| (MIN_MTU..=MAX_MTU).contains(mtu))
}

fn valid_linux_interface_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 15
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
}

async fn mark_terminal(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    current: &resource_reconciliation::Model,
    next_state: ReconciliationState,
    reason_code: &str,
    reason: &str,
) -> Result<(), ReconciliationPlanError> {
    let expected_state =
        ReconciliationState::try_from(current.status.as_str()).map_err(map_reconciliation_error)?;
    reconciliation::transition(
        db,
        ReconciliationTransitionCommand {
            tenant_id,
            reconciliation_id: current.id,
            expected_state,
            expected_revision: current.revision,
            next_state,
            actor_principal_id: principal_id,
            metadata: json!({"stage":"typed_mtu_plan_mapping","reason_code":reason_code,"reason":reason}),
            links: ReconciliationLinks::default(),
        },
    )
    .await
    .map_err(map_reconciliation_error)?;
    Ok(())
}

struct TerminalRejectionContext<'a> {
    tenant_id: Uuid,
    principal_id: Uuid,
    current: &'a resource_reconciliation::Model,
    next_state: ReconciliationState,
    reason_code: &'a str,
    reason: &'a str,
}

async fn terminal_rejection(
    db: &DatabaseConnection,
    context: TerminalRejectionContext<'_>,
    error: ReconciliationPlanError,
) -> Result<ReconciliationPlanError, ReconciliationPlanError> {
    mark_terminal(
        db,
        context.tenant_id,
        context.principal_id,
        context.current,
        context.next_state,
        context.reason_code,
        context.reason,
    )
    .await?;
    Ok(error)
}

async fn terminal_rejection_in_transaction(
    transaction: DatabaseTransaction,
    context: TerminalRejectionContext<'_>,
    error: ReconciliationPlanError,
) -> Result<ReconciliationPlanError, ReconciliationPlanError> {
    reconciliation::transition_in(
        &transaction,
        ReconciliationTransitionCommand {
            tenant_id: context.tenant_id,
            reconciliation_id: context.current.id,
            expected_state: ReconciliationState::Pending,
            expected_revision: context.current.revision,
            next_state: context.next_state,
            actor_principal_id: context.principal_id,
            metadata: json!({ "reason_code": context.reason_code, "reason": context.reason }),
            links: ReconciliationLinks::default(),
        },
    )
    .await
    .map_err(map_reconciliation_error)?;
    transaction.commit().await?;
    Ok(error)
}

fn map_reconciliation_error(error: ReconciliationError) -> ReconciliationPlanError {
    match error {
        ReconciliationError::Database(error) => ReconciliationPlanError::Database(error),
        ReconciliationError::NotFound => ReconciliationPlanError::NotFound,
        ReconciliationError::Unsupported(message) => ReconciliationPlanError::Unsupported(message),
        ReconciliationError::Invalid(message) => ReconciliationPlanError::Invalid(message),
        ReconciliationError::Conflict(message) => ReconciliationPlanError::Conflict(message),
        other => ReconciliationPlanError::Conflict(other.to_string()),
    }
}

fn map_operations_error(error: OperationsError) -> ReconciliationPlanError {
    match error {
        OperationsError::Database(error) => ReconciliationPlanError::Database(error),
        OperationsError::NotFound => ReconciliationPlanError::NotFound,
        OperationsError::PermissionDenied => ReconciliationPlanError::PermissionDenied,
        OperationsError::Invalid(message) => ReconciliationPlanError::Invalid(message.into()),
        OperationsError::Conflict(message) => ReconciliationPlanError::Conflict(message.into()),
        other => ReconciliationPlanError::Conflict(other.to_string()),
    }
}

fn map_discovery_error(error: DeviceDiscoveryError) -> ReconciliationPlanError {
    match error {
        DeviceDiscoveryError::Database(error) => ReconciliationPlanError::Database(error),
        DeviceDiscoveryError::NotFound => ReconciliationPlanError::NotFound,
        DeviceDiscoveryError::Disabled | DeviceDiscoveryError::NotAuthorized => {
            ReconciliationPlanError::PermissionDenied
        }
        DeviceDiscoveryError::Invalid(message) => ReconciliationPlanError::Conflict(message),
        DeviceDiscoveryError::AlreadyRunning => ReconciliationPlanError::Conflict(
            "Discovery is already running for this Authorization".into(),
        ),
        DeviceDiscoveryError::VaultUnavailable => ReconciliationPlanError::Conflict(
            "credential vault is unavailable for fresh Discovery".into(),
        ),
        DeviceDiscoveryError::Adapter(error) => ReconciliationPlanError::Conflict(error.message),
    }
}

fn map_network_error(error: NetworkError) -> ReconciliationPlanError {
    match error {
        NetworkError::Database(error) => ReconciliationPlanError::Database(error),
        NetworkError::NotFound => ReconciliationPlanError::NotFound,
        NetworkError::Invalid(message) => ReconciliationPlanError::Unsupported(message.into()),
        NetworkError::Conflict(message) => ReconciliationPlanError::Conflict(message.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::{bounded_mtu, resolve_interface_mtu, valid_linux_interface_name};
    use serde_json::json;

    #[test]
    fn maps_one_authorized_interface_to_an_exact_normalized_pointer() {
        let evidence = json!({
            "interfaces": [
                {"name":"eth0","mtu":9000},
                {"name":"br0","mtu":1500}
            ]
        });
        let mapped = resolve_interface_mtu(&evidence, "br0").unwrap();
        assert_eq!(mapped.mtu, 1500);
        assert_eq!(mapped.pointer, "/interfaces/1/mtu");
    }

    #[test]
    fn rejects_missing_ambiguous_malformed_and_out_of_range_mtu_evidence() {
        assert!(resolve_interface_mtu(&json!({}), "eth0").is_err());
        assert!(
            resolve_interface_mtu(
                &json!({"interfaces":[{"name":"eth0","mtu":1500},{"name":"eth0","mtu":9000}]}),
                "eth0"
            )
            .is_err()
        );
        assert!(resolve_interface_mtu(&json!({"interfaces":[{"name":"eth0"}]}), "eth0").is_err());
        assert!(
            resolve_interface_mtu(
                &json!({"interfaces":[{"name":"eth0","mtu":"1500"}]}),
                "eth0"
            )
            .is_err()
        );
        assert!(bounded_mtu(&json!(575)).is_none());
        assert!(bounded_mtu(&json!(65_536)).is_none());
        assert!(bounded_mtu(&json!(1500.0)).is_none());
    }

    #[test]
    fn validates_linux_interface_names_before_adapter_mapping() {
        assert!(valid_linux_interface_name("eth0"));
        assert!(valid_linux_interface_name("br0.100"));
        assert!(!valid_linux_interface_name(""));
        assert!(!valid_linux_interface_name("interface-name-too-long"));
        assert!(!valid_linux_interface_name("eth0; reboot"));
    }
}
