//! Production mutation handlers with a fixed, reviewable operation schema.
//!
//! The first handler only sets one Linux interface MTU. Every write is
//! delegated to the approved Operations Plan and the enrolled Device Agent.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use sea_orm::{DatabaseConnection, FromQueryResult};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use uuid::Uuid;

use crate::{
    device_discovery,
    jobs::{JobContext, JobExecutionError, JobHandler, JobHandlerError, JobsError},
    operations::{self, ExecutePlan, PlanDetails, adapter::OperationsAdapterBridge},
};

use super::{execution_error, fetch_all, fetch_one, map_boundary_error};

const MUTATING_JOB_REGISTRATION_ENV: &str = "MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS";
const MUTATION_KIND: &str = super::RESOURCE_INTERFACE_MTU_SET_KIND;
const ADDRESS_MUTATION_KIND: &str = super::RESOURCE_INTERFACE_ADDRESS_MUTATE_KIND;

#[derive(Clone)]
pub struct LinuxInterfaceMtuSetHandler {
    db: DatabaseConnection,
    adapter_bridge: std::sync::Arc<dyn OperationsAdapterBridge>,
}

impl LinuxInterfaceMtuSetHandler {
    pub fn new(
        db: DatabaseConnection,
        adapter_bridge: std::sync::Arc<dyn OperationsAdapterBridge>,
    ) -> Self {
        Self { db, adapter_bridge }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkPlanJobPayload {
    work_plan_id: Uuid,
    task_id: Uuid,
    execution_number: i32,
    task_payload: JsonValue,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MtuTaskInput {
    pub(super) operation_plan_id: Uuid,
    pub(super) plan_digest: String,
}

#[derive(Debug, FromQueryResult)]
struct TaskExecutionBinding {
    work_plan_id: Uuid,
    task_id: Uuid,
    execution_number: i32,
    requested_by_principal_id: Uuid,
    task_type: String,
    task_kind: String,
    task_status: String,
    task_payload: JsonValue,
    work_plan_status: String,
}

#[derive(Debug, FromQueryResult)]
struct ResourceTarget {
    resource_id: Uuid,
}

struct ValidatedInterfaceMutationPlan {
    input: MtuTaskInput,
    interface: String,
    action: String,
    mtu: Option<u64>,
    address: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(dead_code)]
enum MtuCancellationBoundary {
    BeforeResourceReservation,
    BeforeOperationsHandoff,
    AfterApply,
    BeforeRollback,
}

fn should_honor_cancellation(
    boundary: MtuCancellationBoundary,
    cancellation_requested: bool,
) -> bool {
    match boundary {
        MtuCancellationBoundary::BeforeResourceReservation
        | MtuCancellationBoundary::BeforeOperationsHandoff => cancellation_requested,
        MtuCancellationBoundary::AfterApply | MtuCancellationBoundary::BeforeRollback => false,
    }
}

async fn persist_verification_pending_with_retry(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    task_id: Uuid,
    runs: crate::reconciliation_execution::SuccessfulOperationRuns,
) -> Result<(), crate::reconciliation_execution::ReconciliationExecutionError> {
    let mut last_error = None;
    for attempt in 0..3 {
        match crate::reconciliation_execution::mark_verification_pending(
            db, tenant_id, task_id, runs,
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(error) => {
                last_error = Some(error);
                if attempt < 2 {
                    tokio::time::sleep(Duration::from_millis(100 * (attempt + 1))).await;
                }
            }
        }
    }
    Err(last_error.expect("three persistence attempts always retain the last error"))
}

fn failed(code: &'static str, message: &'static str) -> JobHandlerError {
    execution_error(code, message, false)
}

fn map_jobs_error(error: JobsError) -> JobHandlerError {
    match error {
        JobsError::Database(_) => failed(
            "mtu_resource_binding_unavailable",
            "Could not validate the WorkPlan Resource binding",
        ),
        _ => map_boundary_error(error),
    }
}

fn map_operations_error(_error: operations::OperationsError) -> JobHandlerError {
    // Operations owns the detailed, redacted Audit / Run error. The Job error
    // is deliberately bounded and contains no Adapter output or credentials.
    failed(
        "mtu_operations_phase_failed",
        "The approved MTU Operation phase failed; Operations Recovery determines whether the outcome is known",
    )
}

pub(super) fn registration_enabled_from_env() -> bool {
    registration_enabled(std::env::var(MUTATING_JOB_REGISTRATION_ENV).ok().as_deref())
}

pub(super) fn registration_enabled(value: Option<&str>) -> bool {
    value == Some("1")
}

pub(super) fn validate_mtu_task_input(value: JsonValue) -> Result<MtuTaskInput, &'static str> {
    let input: MtuTaskInput = serde_json::from_value(value)
        .map_err(|_| "task_payload must contain only operation_plan_id and plan_digest")?;
    if input.plan_digest.len() != 64
        || !input
            .plan_digest
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err("plan_digest must be a 64-character hexadecimal digest");
    }
    Ok(input)
}

pub(super) fn validate_mtu_values(interface: &str, mtu: u64) -> Result<(), &'static str> {
    if interface.is_empty()
        || interface.len() > 15
        || !interface
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
    {
        return Err("interface must be a valid Linux interface name");
    }
    if !(576..=65_535).contains(&mtu) {
        return Err("MTU must be between 576 and 65535");
    }
    Ok(())
}

async fn validate_plan(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    requester_id: Uuid,
    resource_id: Uuid,
    task_kind: &str,
    input: MtuTaskInput,
) -> Result<ValidatedInterfaceMutationPlan, JobHandlerError> {
    let details = operations::get_plan(db, tenant_id, input.operation_plan_id)
        .await
        .map_err(|_| {
            failed(
                "interface_operation_plan_unavailable",
                "The referenced Operation Plan is unavailable in this Tenant",
            )
        })?;
    operations::validate_reconciliation_mtu_evidence(db, &details, false)
        .await
        .map_err(|_| {
            failed(
                "interface_reconciliation_evidence_invalid",
                "The immutable Reconciliation, Observation, Authorization, and IPAM evidence is no longer valid",
            )
        })?;
    validate_plan_details(
        &details,
        tenant_id,
        requester_id,
        resource_id,
        task_kind,
        &input,
    )?;

    let desired = &details.plan.desired_state;
    let action = desired
        .get("action")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_owned();
    let interface = desired
        .get("interface")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| {
            failed(
                "invalid_interface_operation_plan",
                "The Operation Plan must identify one Interface",
            )
        })?
        .to_owned();
    let (mtu, address) = if task_kind == MUTATION_KIND && action == "set_mtu" {
        let mtu = desired
            .get("mtu")
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| {
                failed(
                    "invalid_mtu_operation_plan",
                    "The Operation Plan must contain an integer MTU value",
                )
            })?;
        validate_mtu_values(&interface, mtu).map_err(|_| {
            failed(
                "invalid_mtu_operation_plan",
                "The Interface or MTU value is outside the supported schema",
            )
        })?;
        (Some(mtu), None)
    } else if task_kind == ADDRESS_MUTATION_KIND
        && matches!(action.as_str(), "add_address" | "remove_address")
    {
        let address = desired
            .get("address")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| {
                failed(
                    "invalid_address_operation_plan",
                    "The Operation Plan must contain an IPv4 or IPv6 CIDR",
                )
            })?;
        if crate::interface_address::canonical_unicast_cidr(address).as_deref() != Some(address) {
            return Err(failed(
                "invalid_address_operation_plan",
                "The Operation Plan address must be a canonical unicast CIDR",
            ));
        }
        if !valid_linux_interface_name(&interface) {
            return Err(failed(
                "invalid_address_operation_plan",
                "The Operation Plan Interface name is invalid",
            ));
        }
        (None, Some(address.to_owned()))
    } else {
        return Err(failed(
            "interface_operation_task_kind_mismatch",
            "The WorkPlan Task kind does not match the approved interface mutation action",
        ));
    };

    let authorization_ids: BTreeMap<Uuid, Uuid> =
        serde_json::from_value(details.plan.adapter_authorizations.clone()).map_err(|_| {
            failed(
                "interface_discovery_authorization_mismatch",
                "The Operation Plan Discovery Authorization mapping is invalid",
            )
        })?;
    if authorization_ids.len() != 1 || !authorization_ids.contains_key(&resource_id) {
        return Err(failed(
            "interface_discovery_authorization_mismatch",
            "The Plan must use exactly one Discovery Authorization for its sole WorkPlan Resource",
        ));
    }
    let authorization_id = authorization_ids[&resource_id];
    let authorization = device_discovery::get_authorization(db, tenant_id, authorization_id)
        .await
        .map_err(|_| {
            failed(
                "interface_discovery_authorization_unavailable",
                "The Plan Discovery Authorization is unavailable",
            )
        })?;
    if authorization.resource_id != resource_id
        || authorization.adapter_id != "linux-native"
        || !authorization.enabled
        || !authorization.read_allowed
        || !authorization.config_change_allowed
        || authorization
            .target
            .get("interface")
            .and_then(JsonValue::as_str)
            != Some(interface.as_str())
    {
        return Err(failed(
            "interface_discovery_authorization_mismatch",
            "The selected Discovery Authorization does not permit this mutation on the target Interface",
        ));
    }
    if let Some(address) = address.as_deref() {
        let binding: operations::ReconciliationMtuBinding = serde_json::from_value(
            details.plan.reconciliation_binding.clone().ok_or_else(|| {
                failed(
                    "address_reconciliation_binding_missing",
                    "The address Plan has no immutable Interface binding",
                )
            })?,
        )
        .map_err(|_| {
            failed(
                "address_reconciliation_binding_invalid",
                "The address Plan Interface binding is invalid",
            )
        })?;
        let assignment = crate::interface_address::resolve_managed_ipam_assignment(
            db,
            tenant_id,
            resource_id,
            binding.interface_id,
            address,
        )
        .await;
        // Inventory Interface identity is bound by the immutable Reconciliation
        // evidence. The shared Operations validator rechecks that binding and
        // the IPAM assignment before every Preview / Apply / Rollback phase.
        if assignment.is_err() {
            return Err(failed(
                "address_ipam_assignment_missing",
                "The address is no longer backed by a fully managed IPAM Assignment",
            ));
        }
        if action == "add_address" {
            let assignment = assignment.expect("checked above");
            if desired.get("scope").and_then(JsonValue::as_str)
                != Some(assignment.linux_scope.as_str())
            {
                return Err(failed(
                    "address_scope_mismatch",
                    "The Operation Plan scope differs from the assigned IPAM address scope",
                ));
            }
        }
    }

    Ok(ValidatedInterfaceMutationPlan {
        input,
        interface,
        action,
        mtu,
        address,
    })
}

fn valid_linux_interface_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 15
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
}

fn validate_plan_details(
    details: &PlanDetails,
    tenant_id: Uuid,
    requester_id: Uuid,
    resource_id: Uuid,
    task_kind: &str,
    input: &MtuTaskInput,
) -> Result<(), JobHandlerError> {
    let desired = &details.plan.desired_state;
    let action = desired.get("action").and_then(JsonValue::as_str);
    let allowed_desired_keys: &[&str] = if task_kind == MUTATION_KIND {
        &["action", "interface", "mtu"]
    } else if task_kind == ADDRESS_MUTATION_KIND {
        &["action", "interface", "address", "scope"]
    } else {
        &[]
    };
    let desired_keys_valid = desired.as_object().is_some_and(|object| {
        object.len() >= 3
            && object
                .keys()
                .all(|key| allowed_desired_keys.contains(&key.as_str()))
    });
    let address_action_valid = task_kind == ADDRESS_MUTATION_KIND
        && matches!(action, Some("add_address" | "remove_address"))
        && desired
            .get("address")
            .and_then(JsonValue::as_str)
            .and_then(crate::interface_address::canonical_unicast_cidr)
            .as_deref()
            == desired.get("address").and_then(JsonValue::as_str)
        && (if action == Some("add_address") {
            desired.as_object().is_some_and(|object| object.len() == 4)
                && desired
                    .get("scope")
                    .and_then(JsonValue::as_str)
                    .is_some_and(|scope| matches!(scope, "global" | "link"))
        } else {
            desired.as_object().is_some_and(|object| object.len() == 3)
                && desired.get("scope").is_none()
        });
    let mutation_action_valid = (task_kind == MUTATION_KIND
        && action == Some("set_mtu")
        && desired["mtu"].as_u64().is_some())
        || address_action_valid;
    let digest_matches = details.plan.plan_digest.as_deref() == Some(input.plan_digest.as_str());
    let approval_matches = details.approvals.iter().any(|approval| {
        approval.currently_valid
            && approval.decision == "approved"
            && approval.plan_digest == input.plan_digest
            && approval.approver_principal_id != requester_id
            && Some(approval.preview_id) == details.plan.preview_id
            && approval.preview_revision == details.plan.preview_revision
            && details
                .plan
                .expires_at
                .is_some_and(|preview_expiry| approval.expires_at <= preview_expiry)
    });
    if details.plan.tenant_id != tenant_id
        || details.plan.id != input.operation_plan_id
        || details.plan.adapter_id != "linux-native"
        || details.plan.operation != "configure-interface"
        || details.plan.requested_by_principal_id != requester_id
        || details.resource_ids != [resource_id]
        || details.plan.status != "approved"
        || !details.plan.approval_required
        || !digest_matches
        || !approval_matches
        || !details.plan.backup_supported
        || !details.plan.rollback_supported
        || details.plan.validation.as_array().is_none_or(|checks| {
            checks.is_empty()
                || checks
                    .iter()
                    .any(|check| check.get("passed").and_then(JsonValue::as_bool) != Some(true))
        })
        || details.steps.len() != 1
        || details.steps[0].resource_id != Some(resource_id)
        || details.steps[0].capability != "config.validate"
        || !desired_keys_valid
        || !mutation_action_valid
    {
        return Err(failed(
            "interface_operation_plan_rejected",
            "The Plan must be current, approved for this requester and Resource, and contain one rollback-capable typed Linux interface mutation",
        ));
    }
    Ok(())
}

#[async_trait]
impl JobHandler for LinuxInterfaceMtuSetHandler {
    async fn execute(
        &self,
        context: JobContext,
        payload: JsonValue,
    ) -> Result<JsonValue, JobHandlerError> {
        let job_payload: WorkPlanJobPayload = serde_json::from_value(payload).map_err(|_| {
            failed(
                "invalid_mtu_workplan_job_payload",
                "The WorkPlan Job execution payload is invalid",
            )
        })?;

        let binding: TaskExecutionBinding = fetch_one(
            &self.db,
            "SELECT link.work_plan_id,link.task_id,link.execution_number,link.requested_by_principal_id, \
                    task.task_type,task.task_kind,task.status AS task_status,task.task_payload,plan.status AS work_plan_status \
             FROM work_plan_task_jobs link \
             JOIN work_plan_tasks task ON task.tenant_id=link.tenant_id AND task.work_plan_id=link.work_plan_id AND task.id=link.task_id \
             JOIN work_plans plan ON plan.tenant_id=link.tenant_id AND plan.id=link.work_plan_id \
             WHERE link.tenant_id=$1 AND link.job_id=$2",
            vec![context.lease().tenant_id.into(), context.lease().job_id.into()],
        )
        .await
        .map_err(|_| {
            failed(
                "mtu_task_binding_unavailable",
                "Could not load the WorkPlan Task execution binding",
            )
        })?
        .ok_or_else(|| {
            failed(
                "mtu_task_binding_not_found",
                "The Job is not linked to a WorkPlan Task in this Tenant",
            )
        })?;

        if binding.work_plan_id != job_payload.work_plan_id
            || binding.task_id != job_payload.task_id
            || binding.execution_number != job_payload.execution_number
            || binding.task_payload != job_payload.task_payload
            || !matches!(
                binding.task_kind.as_str(),
                MUTATION_KIND | ADDRESS_MUTATION_KIND
            )
            || binding.task_type != "automated"
            || binding.task_status != "running"
            || binding.work_plan_status != "in_progress"
        {
            return Err(failed(
                "mtu_task_execution_binding_changed",
                "The WorkPlan Task no longer matches this interface mutation Job execution",
            ));
        }

        let input = validate_mtu_task_input(binding.task_payload).map_err(|_| {
            failed(
                "invalid_mtu_task_input",
                "The Task payload must contain only an Operation Plan ID and Plan digest",
            )
        })?;
        let targets: Vec<ResourceTarget> = fetch_all(
            &self.db,
            "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
            vec![context.lease().tenant_id.into(), binding.work_plan_id.into()],
        )
        .await
        .map_err(|_| {
            failed(
                "mtu_task_resource_targets_unavailable",
                "Could not load the WorkPlan Resource targets",
            )
        })?;
        if targets.len() != 1 {
            return Err(failed(
                "mtu_task_resource_target_count_rejected",
                "The MTU Job requires exactly one WorkPlan Resource target",
            ));
        }
        let resource_id = targets[0].resource_id;
        let plan = validate_plan(
            &self.db,
            context.lease().tenant_id,
            binding.requested_by_principal_id,
            resource_id,
            &binding.task_kind,
            input,
        )
        .await?;

        if should_honor_cancellation(
            MtuCancellationBoundary::BeforeResourceReservation,
            context.is_cancelled(),
        ) {
            return Err(JobHandlerError::Cancelled {
                reason: "MTU operation was cancelled before Resource reservation".into(),
            });
        }
        context
            .ensure_lease_current()
            .await
            .map_err(map_jobs_error)?;
        context
            .reserve_resources_for_operations(&[resource_id])
            .await
            .map_err(map_jobs_error)?;

        if should_honor_cancellation(
            MtuCancellationBoundary::BeforeOperationsHandoff,
            context.is_cancelled(),
        ) {
            return Err(JobHandlerError::Cancelled {
                reason: "MTU operation was cancelled before Operations handoff".into(),
            });
        }
        context
            .ensure_lease_current()
            .await
            .map_err(map_jobs_error)?;

        let execute = ExecutePlan {
            plan_digest: plan.input.plan_digest.clone(),
        };
        let applied = operations::apply_plan_for_job(
            &self.db,
            self.adapter_bridge.as_ref(),
            context.lease(),
            plan.input.operation_plan_id,
            ExecutePlan {
                plan_digest: execute.plan_digest.clone(),
            },
        )
        .await
        .map_err(map_operations_error)?;
        if applied.run.status != "succeeded" {
            return Err(failed(
                "mtu_apply_not_succeeded",
                "The Operations Apply phase did not complete successfully",
            ));
        }

        // Once Apply succeeded, cancellation cannot end this handler. The
        // verified state or a confirmed Rollback must be established first.
        context
            .ensure_lease_current()
            .await
            .map_err(map_jobs_error)?;
        let verified = operations::verify_plan_for_job(
            &self.db,
            self.adapter_bridge.as_ref(),
            context.lease(),
            plan.input.operation_plan_id,
            execute,
        )
        .await
        .map_err(map_operations_error)?;

        if verified.run.status == "succeeded" {
            persist_verification_pending_with_retry(
                &self.db,
                context.lease().tenant_id,
                binding.task_id,
                crate::reconciliation_execution::SuccessfulOperationRuns {
                    job_id: context.lease().job_id,
                    job_attempt_number: context.lease().attempt_number,
                    job_generation: context.lease().generation,
                    apply_run_id: applied.run.id,
                    verify_run_id: verified.run.id,
                },
            )
            .await
            .map_err(|_| {
                failed(
                    "mtu_readback_schedule_failed",
                    "MTU Apply and Operations Verify succeeded, but durable Discovery read-back could not be scheduled",
                )
            })?;
            let result = json!({
                "operation": plan.action,
                "operation_plan_id": plan.input.operation_plan_id,
                "plan_digest": plan.input.plan_digest,
                "apply_run_id": applied.run.id,
                "verify_run_id": verified.run.id,
                "resource_id": resource_id,
                "interface": plan.interface,
                "mtu": plan.mtu,
                "address": plan.address,
                "outcome": "apply_verified_readback_pending",
                "desired_state_verified": false,
                "readback_required": true
            });
            return Ok(result);
        }

        // A completed Verify failure is a known mismatch. Use the approved
        // Plan's saved pre-change backup and the same Job-to-Operations
        // handoff to compensate. Any Rollback error stays Indeterminate via
        // the normal NonReplayable Job / Operations recovery rules.
        // Cancellation after Apply still requires the approved compensating
        // Rollback when Verify reports a known mismatch.
        context
            .ensure_lease_current()
            .await
            .map_err(map_jobs_error)?;
        let rolled_back = operations::rollback_plan_for_job(
            &self.db,
            self.adapter_bridge.as_ref(),
            context.lease(),
            plan.input.operation_plan_id,
            ExecutePlan {
                plan_digest: plan.input.plan_digest.clone(),
            },
        )
        .await
        .map_err(map_operations_error)?;
        if rolled_back.run.status != "succeeded" || rolled_back.plan.plan.status != "rolled_back" {
            return Err(failed(
                "mtu_rollback_not_succeeded",
                "MTU verification failed and the compensating Rollback did not complete successfully",
            ));
        }

        Err(JobHandlerError::FailedAfterCompensation(
            JobExecutionError::new(
                "mtu_verification_failed_rolled_back",
                "MTU verification failed; the original interface configuration was restored successfully",
                false,
            ),
        ))
    }
}

fn bridge_vlan_verify_requires_rollback(status: &str) -> bool {
    status == "failed"
}

/// A narrowly scoped WorkPlan handler for the two Linux Bridge VLAN
/// configuration operations supported by Operations and the Device Agent.
/// The Task stores only an approved Operation Plan identity and its digest.
#[derive(Clone)]
pub struct LinuxBridgeVlanMutationHandler {
    db: DatabaseConnection,
    adapter_bridge: std::sync::Arc<dyn OperationsAdapterBridge>,
    task_kind: &'static str,
    expected_action: &'static str,
}

impl LinuxBridgeVlanMutationHandler {
    pub fn new(
        db: DatabaseConnection,
        adapter_bridge: std::sync::Arc<dyn OperationsAdapterBridge>,
        task_kind: &'static str,
        expected_action: &'static str,
    ) -> Self {
        Self {
            db,
            adapter_bridge,
            task_kind,
            expected_action,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "action", deny_unknown_fields)]
enum BridgeVlanMutationIntent {
    #[serde(rename = "set_bridge_vlan_filtering")]
    SetFiltering { interface: String, enabled: bool },
    #[serde(rename = "set_bridge_vlan_membership")]
    SetMembership {
        interface: String,
        bridge_interface: String,
        vlan_id: u64,
        present: bool,
        tagged: bool,
        pvid: bool,
    },
}

impl BridgeVlanMutationIntent {
    fn action(&self) -> &'static str {
        match self {
            Self::SetFiltering { .. } => "set_bridge_vlan_filtering",
            Self::SetMembership { .. } => "set_bridge_vlan_membership",
        }
    }

    fn interface(&self) -> &str {
        match self {
            Self::SetFiltering { interface, .. } | Self::SetMembership { interface, .. } => {
                interface
            }
        }
    }

    fn expected_state(&self) -> JsonValue {
        match self {
            Self::SetFiltering { enabled, .. } => json!({ "enabled": enabled }),
            Self::SetMembership {
                bridge_interface,
                vlan_id,
                present,
                tagged,
                pvid,
                ..
            } => json!({
                "bridge_interface": bridge_interface,
                "vlan_id": vlan_id,
                "present": present,
                "tagged": tagged,
                "pvid": pvid
            }),
        }
    }
}

struct ValidatedBridgeVlanPlan {
    input: MtuTaskInput,
    intent: BridgeVlanMutationIntent,
}

fn validate_bridge_vlan_intent(
    value: &JsonValue,
) -> Result<BridgeVlanMutationIntent, &'static str> {
    let intent: BridgeVlanMutationIntent = serde_json::from_value(value.clone())
        .map_err(|_| "desired_state must match one supported typed Bridge VLAN mutation")?;
    if !valid_bridge_vlan_interface_name(intent.interface()) {
        return Err("Bridge VLAN mutation interface must be a valid Linux interface name");
    }
    match &intent {
        BridgeVlanMutationIntent::SetFiltering { .. } => {}
        BridgeVlanMutationIntent::SetMembership {
            interface,
            bridge_interface,
            vlan_id,
            present,
            tagged,
            pvid,
        } => {
            if !valid_bridge_vlan_interface_name(bridge_interface) || bridge_interface == interface
            {
                return Err("Bridge VLAN membership requires a different valid Bridge interface");
            }
            if !(1..=4094).contains(vlan_id) {
                return Err("Bridge VLAN membership VLAN ID must be between 1 and 4094");
            }
            if (*pvid && *tagged) || (!*tagged && !*present) {
                return Err(
                    "PVID must be untagged, and an absent membership cannot carry VLAN flags",
                );
            }
        }
    }
    Ok(intent)
}

fn valid_bridge_vlan_interface_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 15
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-:".contains(&byte))
}

fn validate_bridge_vlan_plan_details(
    details: &PlanDetails,
    tenant_id: Uuid,
    requester_id: Uuid,
    resource_id: Uuid,
    input: &MtuTaskInput,
    expected_action: &str,
) -> Result<BridgeVlanMutationIntent, JobHandlerError> {
    let intent = validate_bridge_vlan_intent(&details.plan.desired_state).map_err(|_| {
        failed(
            "invalid_bridge_vlan_operation_plan",
            "The Operation Plan does not contain a supported typed Bridge VLAN mutation",
        )
    })?;
    let digest_matches = details.plan.plan_digest.as_deref() == Some(input.plan_digest.as_str());
    let approval_matches = details.approvals.iter().any(|approval| {
        approval.currently_valid
            && approval.decision == "approved"
            && approval.plan_digest == input.plan_digest
            && approval.approver_principal_id != requester_id
            && Some(approval.preview_id) == details.plan.preview_id
            && approval.preview_revision == details.plan.preview_revision
            && details
                .plan
                .expires_at
                .is_some_and(|preview_expiry| approval.expires_at <= preview_expiry)
    });
    if details.plan.tenant_id != tenant_id
        || details.plan.id != input.operation_plan_id
        || details.plan.adapter_id != "linux-native"
        || details.plan.operation != "configure-interface"
        || details.plan.requested_by_principal_id != requester_id
        || details.resource_ids != [resource_id]
        || details.plan.status != "approved"
        || !details.plan.approval_required
        || !digest_matches
        || !approval_matches
        || !details.plan.backup_supported
        || !details.plan.rollback_supported
        || details.plan.validation.as_array().is_none_or(|checks| {
            checks.is_empty()
                || checks
                    .iter()
                    .any(|check| check.get("passed").and_then(JsonValue::as_bool) != Some(true))
        })
        || details.steps.len() != 1
        || details.steps[0].resource_id != Some(resource_id)
        || details.steps[0].capability != "config.validate"
        || intent.action() != expected_action
    {
        return Err(failed(
            "bridge_vlan_operation_plan_rejected",
            "The Plan must be current, approved by a different Principal, and contain one rollback-capable Bridge VLAN operation for this Resource",
        ));
    }
    Ok(intent)
}

async fn validate_bridge_vlan_plan(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    requester_id: Uuid,
    resource_id: Uuid,
    input: MtuTaskInput,
    expected_action: &str,
) -> Result<ValidatedBridgeVlanPlan, JobHandlerError> {
    let details = operations::get_plan(db, tenant_id, input.operation_plan_id)
        .await
        .map_err(|_| {
            failed(
                "bridge_vlan_operation_plan_unavailable",
                "The referenced Bridge VLAN Operation Plan is unavailable in this Tenant",
            )
        })?;
    let intent = validate_bridge_vlan_plan_details(
        &details,
        tenant_id,
        requester_id,
        resource_id,
        &input,
        expected_action,
    )?;

    let authorization_ids: BTreeMap<Uuid, Uuid> =
        serde_json::from_value(details.plan.adapter_authorizations.clone()).map_err(|_| {
            failed(
                "bridge_vlan_discovery_authorization_mismatch",
                "The Bridge VLAN Plan Discovery Authorization mapping is invalid",
            )
        })?;
    if authorization_ids.len() != 1 || !authorization_ids.contains_key(&resource_id) {
        return Err(failed(
            "bridge_vlan_discovery_authorization_mismatch",
            "The Bridge VLAN Plan must use exactly one Discovery Authorization for its sole Resource",
        ));
    }
    let authorization =
        device_discovery::get_authorization(db, tenant_id, authorization_ids[&resource_id])
            .await
            .map_err(|_| {
                failed(
                    "bridge_vlan_discovery_authorization_unavailable",
                    "The Bridge VLAN Plan Discovery Authorization is unavailable",
                )
            })?;
    if authorization.resource_id != resource_id
        || authorization.adapter_id != "linux-native"
        || !authorization.enabled
        || !authorization.read_allowed
        || !authorization.config_change_allowed
        || authorization
            .target
            .get("interface")
            .and_then(JsonValue::as_str)
            != Some(intent.interface())
    {
        return Err(failed(
            "bridge_vlan_discovery_authorization_mismatch",
            "The selected Discovery Authorization does not permit this Bridge VLAN mutation on the planned interface",
        ));
    }

    Ok(ValidatedBridgeVlanPlan { input, intent })
}

#[async_trait]
impl JobHandler for LinuxBridgeVlanMutationHandler {
    async fn execute(
        &self,
        context: JobContext,
        payload: JsonValue,
    ) -> Result<JsonValue, JobHandlerError> {
        let job_payload: WorkPlanJobPayload = serde_json::from_value(payload).map_err(|_| {
            failed(
                "invalid_bridge_vlan_workplan_job_payload",
                "The Bridge VLAN WorkPlan Job execution payload is invalid",
            )
        })?;
        let binding: TaskExecutionBinding = fetch_one(
            &self.db,
            "SELECT link.work_plan_id,link.task_id,link.execution_number,link.requested_by_principal_id, \
                    task.task_type,task.task_kind,task.status AS task_status,task.task_payload,plan.status AS work_plan_status \
             FROM work_plan_task_jobs link \
             JOIN work_plan_tasks task ON task.tenant_id=link.tenant_id AND task.work_plan_id=link.work_plan_id AND task.id=link.task_id \
             JOIN work_plans plan ON plan.tenant_id=link.tenant_id AND plan.id=link.work_plan_id \
             WHERE link.tenant_id=$1 AND link.job_id=$2",
            vec![context.lease().tenant_id.into(), context.lease().job_id.into()],
        )
        .await
        .map_err(|_| {
            failed(
                "bridge_vlan_task_binding_unavailable",
                "Could not load the Bridge VLAN WorkPlan Task execution binding",
            )
        })?
        .ok_or_else(|| {
            failed(
                "bridge_vlan_task_binding_not_found",
                "The Job is not linked to a Bridge VLAN WorkPlan Task in this Tenant",
            )
        })?;
        if binding.work_plan_id != job_payload.work_plan_id
            || binding.task_id != job_payload.task_id
            || binding.execution_number != job_payload.execution_number
            || binding.task_payload != job_payload.task_payload
            || binding.task_kind != self.task_kind
            || binding.task_type != "automated"
            || binding.task_status != "running"
            || binding.work_plan_status != "in_progress"
        {
            return Err(failed(
                "bridge_vlan_task_execution_binding_changed",
                "The WorkPlan Task no longer matches this Bridge VLAN Job execution",
            ));
        }
        let input = validate_mtu_task_input(binding.task_payload).map_err(|_| {
            failed(
                "invalid_bridge_vlan_task_input",
                "The Bridge VLAN Task payload must contain only an Operation Plan ID and Plan digest",
            )
        })?;
        let targets: Vec<ResourceTarget> = fetch_all(
            &self.db,
            "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
            vec![context.lease().tenant_id.into(), binding.work_plan_id.into()],
        )
        .await
        .map_err(|_| {
            failed(
                "bridge_vlan_task_resource_targets_unavailable",
                "Could not load the Bridge VLAN WorkPlan Resource targets",
            )
        })?;
        if targets.len() != 1 {
            return Err(failed(
                "bridge_vlan_task_resource_target_count_rejected",
                "A Bridge VLAN mutation Job requires exactly one WorkPlan Resource target",
            ));
        }
        let resource_id = targets[0].resource_id;
        let plan = validate_bridge_vlan_plan(
            &self.db,
            context.lease().tenant_id,
            binding.requested_by_principal_id,
            resource_id,
            input,
            self.expected_action,
        )
        .await?;

        if context.is_cancelled() {
            return Err(JobHandlerError::Cancelled {
                reason: "Bridge VLAN operation was cancelled before Resource reservation".into(),
            });
        }
        context
            .ensure_lease_current()
            .await
            .map_err(map_jobs_error)?;
        context
            .reserve_resources_for_operations(&[resource_id])
            .await
            .map_err(map_jobs_error)?;
        if context.is_cancelled() {
            return Err(JobHandlerError::Cancelled {
                reason: "Bridge VLAN operation was cancelled before Operations handoff".into(),
            });
        }
        context
            .ensure_lease_current()
            .await
            .map_err(map_jobs_error)?;

        let execute = ExecutePlan {
            plan_digest: plan.input.plan_digest.clone(),
        };
        let applied = operations::apply_plan_for_job(
            &self.db,
            self.adapter_bridge.as_ref(),
            context.lease(),
            plan.input.operation_plan_id,
            ExecutePlan {
                plan_digest: execute.plan_digest.clone(),
            },
        )
        .await
        .map_err(|_| {
            failed(
                "bridge_vlan_operations_phase_failed",
                "The approved Bridge VLAN Apply phase failed; Operations Recovery determines whether the outcome is known",
            )
        })?;
        if applied.run.status != "succeeded" {
            return Err(failed(
                "bridge_vlan_apply_not_succeeded",
                "The Bridge VLAN Operations Apply phase did not complete successfully",
            ));
        }

        // After an Apply boundary has been crossed, cancellation cannot skip
        // the read-back or the approved compensating Rollback.
        context
            .ensure_lease_current()
            .await
            .map_err(map_jobs_error)?;
        let verified = operations::verify_plan_for_job(
            &self.db,
            self.adapter_bridge.as_ref(),
            context.lease(),
            plan.input.operation_plan_id,
            execute,
        )
        .await
        .map_err(|_| {
            failed(
                "bridge_vlan_operations_phase_failed",
                "The approved Bridge VLAN Verify phase failed; Operations Recovery determines whether the outcome is known",
            )
        })?;
        if verified.run.status == "succeeded" {
            return Ok(json!({
                "operation": self.task_kind,
                "operation_plan_id": plan.input.operation_plan_id,
                "plan_digest": plan.input.plan_digest,
                "apply_run_id": applied.run.id,
                "verify_run_id": verified.run.id,
                "resource_id": resource_id,
                "action": plan.intent.action(),
                "interface": plan.intent.interface(),
                "desired_state": plan.intent.expected_state(),
                "outcome": "apply_verified"
            }));
        }
        if !bridge_vlan_verify_requires_rollback(&verified.run.status) {
            return Err(failed(
                "bridge_vlan_verify_outcome_indeterminate",
                "Bridge VLAN Verify did not produce a known mismatch. Automatic Rollback is blocked until Operations Recovery establishes the outcome",
            ));
        }

        context
            .ensure_lease_current()
            .await
            .map_err(map_jobs_error)?;
        let rolled_back = operations::rollback_plan_for_job(
            &self.db,
            self.adapter_bridge.as_ref(),
            context.lease(),
            plan.input.operation_plan_id,
            ExecutePlan {
                plan_digest: plan.input.plan_digest.clone(),
            },
        )
        .await
        .map_err(|_| {
            failed(
                "bridge_vlan_operations_phase_failed",
                "The Bridge VLAN verification failed and Rollback outcome is unknown; Operations Recovery is required",
            )
        })?;
        if rolled_back.run.status != "succeeded" || rolled_back.plan.plan.status != "rolled_back" {
            return Err(failed(
                "bridge_vlan_rollback_not_succeeded",
                "Bridge VLAN verification failed and the compensating Rollback did not complete successfully",
            ));
        }
        Err(JobHandlerError::FailedAfterCompensation(
            JobExecutionError::new(
                "bridge_vlan_verification_failed_rolled_back",
                "Bridge VLAN verification failed; the saved configuration was restored successfully",
                false,
            ),
        ))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        BridgeVlanMutationIntent, MtuCancellationBoundary, bridge_vlan_verify_requires_rollback,
        should_honor_cancellation, validate_bridge_vlan_intent,
    };

    #[test]
    fn mtu_cancellation_is_only_honored_before_resource_reservation_or_handoff() {
        assert!(should_honor_cancellation(
            MtuCancellationBoundary::BeforeResourceReservation,
            true
        ));
        assert!(should_honor_cancellation(
            MtuCancellationBoundary::BeforeOperationsHandoff,
            true
        ));
        assert!(!should_honor_cancellation(
            MtuCancellationBoundary::AfterApply,
            true
        ));
        assert!(!should_honor_cancellation(
            MtuCancellationBoundary::BeforeRollback,
            true
        ));
        assert!(!should_honor_cancellation(
            MtuCancellationBoundary::BeforeOperationsHandoff,
            false
        ));
    }

    #[test]
    fn bridge_vlan_mutation_intents_are_typed_and_reject_unsafe_flags() {
        let filtering = validate_bridge_vlan_intent(
            &json!({"action":"set_bridge_vlan_filtering","interface":"br0","enabled":true}),
        )
        .expect("valid filtering intent is accepted");
        assert!(matches!(
            filtering,
            BridgeVlanMutationIntent::SetFiltering { enabled: true, .. }
        ));

        let membership = validate_bridge_vlan_intent(
            &json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":20,"present":true,"tagged":false,"pvid":true}),
        )
        .expect("valid untagged PVID intent is accepted");
        assert!(matches!(
            membership,
            BridgeVlanMutationIntent::SetMembership {
                vlan_id: 20,
                pvid: true,
                ..
            }
        ));

        for invalid in [
            json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":4095,"present":true,"tagged":true,"pvid":false}),
            json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":20,"present":true,"tagged":true,"pvid":true}),
            json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"eth0","vlan_id":20,"present":true,"tagged":true,"pvid":false}),
            json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":20,"present":false,"tagged":false,"pvid":false}),
            json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":20,"present":true,"tagged":true,"pvid":false,"command":"ip link"}),
        ] {
            assert!(
                validate_bridge_vlan_intent(&invalid).is_err(),
                "unsafe intent should be rejected: {invalid}"
            );
        }
    }

    #[test]
    fn bridge_vlan_rollback_requires_a_known_verify_failure() {
        assert!(bridge_vlan_verify_requires_rollback("failed"));
        assert!(!bridge_vlan_verify_requires_rollback("succeeded"));
        assert!(!bridge_vlan_verify_requires_rollback("indeterminate"));
        assert!(!bridge_vlan_verify_requires_rollback("running"));
    }
}
