//! Typed WorkPlan handler for Linux Bridge Port Join / Leave mutations.

use std::collections::BTreeMap;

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

const MUTATION_KIND: &str = super::RESOURCE_BRIDGE_PORT_MEMBERSHIP_SET_KIND;

#[derive(Clone)]
pub struct LinuxBridgePortMembershipSetHandler {
    db: DatabaseConnection,
    adapter_bridge: std::sync::Arc<dyn OperationsAdapterBridge>,
}

impl LinuxBridgePortMembershipSetHandler {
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

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct BridgePortTaskInput {
    operation_plan_id: Uuid,
    plan_digest: String,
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

struct ValidatedBridgePortPlan {
    input: BridgePortTaskInput,
    interface: String,
    bridge_interface: String,
    present: bool,
    observed_master: Option<String>,
}

fn failed(code: &'static str, message: &'static str) -> JobHandlerError {
    execution_error(code, message, false)
}

fn map_jobs_error(error: JobsError) -> JobHandlerError {
    match error {
        JobsError::Database(_) => failed(
            "bridge_port_resource_binding_unavailable",
            "Could not validate the WorkPlan Resource binding",
        ),
        _ => map_boundary_error(error),
    }
}

fn map_operations_error(_error: operations::OperationsError) -> JobHandlerError {
    failed(
        "bridge_port_operations_phase_failed",
        "The approved Bridge Port Operation phase failed. Operations Recovery determines whether the outcome is known",
    )
}

fn validate_task_input(value: JsonValue) -> Result<BridgePortTaskInput, &'static str> {
    let input: BridgePortTaskInput = serde_json::from_value(value)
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

fn valid_interface_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 15
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
}

fn observed_interface<'a>(
    before_state: &'a JsonValue,
    name: &str,
) -> Result<&'a JsonValue, &'static str> {
    let interfaces = before_state
        .get("interfaces")
        .and_then(JsonValue::as_array)
        .ok_or("the Preview does not contain an interface observation")?;
    let mut matches = interfaces
        .iter()
        .filter(|item| item.get("name").and_then(JsonValue::as_str) == Some(name));
    let selected = matches
        .next()
        .ok_or("the authorized interface is missing from the Preview observation")?;
    if matches.next().is_some() {
        return Err("the authorized interface is duplicated in the Preview observation");
    }
    Ok(selected)
}

fn validate_plan_details(
    details: &PlanDetails,
    tenant_id: Uuid,
    requester_id: Uuid,
    resource_id: Uuid,
    input: &BridgePortTaskInput,
) -> Result<(String, String, bool, Option<String>), JobHandlerError> {
    let desired = &details.plan.desired_state;
    let interface = desired["interface"]
        .as_str()
        .filter(|value| valid_interface_name(value))
        .ok_or_else(|| {
            failed(
                "invalid_bridge_port_operation_plan",
                "The Operation Plan must contain one valid Port interface name",
            )
        })?
        .to_owned();
    let bridge_interface = desired["bridge_interface"]
        .as_str()
        .filter(|value| valid_interface_name(value) && *value != interface)
        .ok_or_else(|| {
            failed(
                "invalid_bridge_port_operation_plan",
                "The Operation Plan must contain a different valid Bridge interface name",
            )
        })?
        .to_owned();
    let present = desired["present"].as_bool().ok_or_else(|| {
        failed(
            "invalid_bridge_port_operation_plan",
            "The Operation Plan must contain a boolean membership state",
        )
    })?;
    let desired_keys_valid = desired.as_object().is_some_and(|object| {
        object.len() == 4
            && object.keys().all(|key| {
                ["action", "interface", "bridge_interface", "present"].contains(&key.as_str())
            })
    });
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
                .is_some_and(|expiry| approval.expires_at <= expiry)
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
        || !details.plan.management_connection_risk
        || details.plan.risk_level != "critical"
        || details.plan.validation.as_array().is_none_or(|checks| {
            checks.is_empty()
                || checks
                    .iter()
                    .any(|check| check.get("passed").and_then(JsonValue::as_bool) != Some(true))
        })
        || details.steps.len() != 1
        || details.steps[0].resource_id != Some(resource_id)
        || details.steps[0].capability != "config.validate"
        || !details.steps[0].rollback_supported
        || details.steps[0].desired_state != *desired
        || !details.steps[0].management_connection_risk
        || !desired_keys_valid
        || desired["action"] != "set_bridge_port_membership"
    {
        return Err(failed(
            "bridge_port_operation_plan_rejected",
            "The Plan must be current, critically risk-approved by a second principal, and contain one rollback-capable Bridge Port mutation",
        ));
    }
    let before_state = details.steps[0].before_state.as_ref().ok_or_else(|| {
        failed(
            "bridge_port_observed_state_missing",
            "The Preview must contain the pre-change Bridge and Port observations",
        )
    })?;
    let bridge = observed_interface(before_state, &bridge_interface).map_err(|_| {
        failed(
            "bridge_port_observed_state_invalid",
            "The Preview must identify the selected Bridge exactly once",
        )
    })?;
    let port = observed_interface(before_state, &interface).map_err(|_| {
        failed(
            "bridge_port_observed_state_invalid",
            "The Preview must identify the selected Port exactly once",
        )
    })?;
    if bridge.get("kind").and_then(JsonValue::as_str) != Some("bridge")
        || matches!(
            port.get("kind").and_then(JsonValue::as_str),
            Some("bridge" | "bond" | "tunnel")
        )
    {
        return Err(failed(
            "bridge_port_observed_state_invalid",
            "The Preview does not show a compatible Linux Bridge and Port pair",
        ));
    }
    let observed_master = port
        .get("master")
        .and_then(JsonValue::as_str)
        .map(str::to_owned);
    if (present && observed_master.is_some())
        || (!present && observed_master.as_deref() != Some(bridge_interface.as_str()))
    {
        return Err(failed(
            "bridge_port_observed_state_changed",
            "The Port master in the Preview does not match the approved Join or Leave precondition",
        ));
    }
    Ok((interface, bridge_interface, present, observed_master))
}

async fn validate_plan(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    requester_id: Uuid,
    resource_id: Uuid,
    input: BridgePortTaskInput,
) -> Result<ValidatedBridgePortPlan, JobHandlerError> {
    let details = operations::get_plan(db, tenant_id, input.operation_plan_id)
        .await
        .map_err(|_| {
            failed(
                "bridge_port_operation_plan_unavailable",
                "The referenced Operation Plan is unavailable in this Tenant",
            )
        })?;
    let (interface, bridge_interface, present, observed_master) =
        validate_plan_details(&details, tenant_id, requester_id, resource_id, &input)?;
    let authorization_ids: BTreeMap<Uuid, Uuid> =
        serde_json::from_value(details.plan.adapter_authorizations.clone()).map_err(|_| {
            failed(
                "bridge_port_operation_plan_invalid",
                "The Operation Plan Discovery Authorization mapping is invalid",
            )
        })?;
    if authorization_ids.len() != 1 || !authorization_ids.contains_key(&resource_id) {
        return Err(failed(
            "bridge_port_discovery_authorization_mismatch",
            "The Bridge Port Plan must use exactly one Discovery Authorization for its sole WorkPlan Resource",
        ));
    }
    let authorization =
        device_discovery::get_authorization(db, tenant_id, authorization_ids[&resource_id])
            .await
            .map_err(|_| {
                failed(
                    "bridge_port_discovery_authorization_unavailable",
                    "The selected Discovery Authorization is unavailable",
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
            "bridge_port_discovery_authorization_mismatch",
            "The Discovery Authorization does not permit this Port on the selected Resource",
        ));
    }
    Ok(ValidatedBridgePortPlan {
        input,
        interface,
        bridge_interface,
        present,
        observed_master,
    })
}

#[async_trait]
impl JobHandler for LinuxBridgePortMembershipSetHandler {
    async fn execute(
        &self,
        context: JobContext,
        payload: JsonValue,
    ) -> Result<JsonValue, JobHandlerError> {
        let job_payload: WorkPlanJobPayload = serde_json::from_value(payload).map_err(|_| {
            failed(
                "invalid_bridge_port_workplan_job_payload",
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
        .map_err(|_| failed(
            "bridge_port_task_binding_unavailable",
            "Could not load the WorkPlan Task execution binding",
        ))?
        .ok_or_else(|| failed(
            "bridge_port_task_binding_not_found",
            "The Job is not linked to a WorkPlan Task in this Tenant",
        ))?;
        if binding.work_plan_id != job_payload.work_plan_id
            || binding.task_id != job_payload.task_id
            || binding.execution_number != job_payload.execution_number
            || binding.task_payload != job_payload.task_payload
            || binding.task_kind != MUTATION_KIND
            || binding.task_type != "automated"
            || binding.task_status != "running"
            || binding.work_plan_status != "in_progress"
        {
            return Err(failed(
                "bridge_port_task_execution_binding_changed",
                "The WorkPlan Task no longer matches this Bridge Port Job execution",
            ));
        }
        let input = validate_task_input(binding.task_payload).map_err(|_| {
            failed(
                "invalid_bridge_port_task_input",
                "The Task payload must contain only an Operation Plan ID and Plan digest",
            )
        })?;
        let targets: Vec<ResourceTarget> = fetch_all(
            &self.db,
            "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
            vec![context.lease().tenant_id.into(), binding.work_plan_id.into()],
        )
        .await
        .map_err(|_| failed(
            "bridge_port_task_resource_targets_unavailable",
            "Could not load the WorkPlan Resource targets",
        ))?;
        if targets.len() != 1 {
            return Err(failed(
                "bridge_port_task_resource_target_count_rejected",
                "The Bridge Port Job requires exactly one WorkPlan Resource target",
            ));
        }
        let resource_id = targets[0].resource_id;
        let plan = validate_plan(
            &self.db,
            context.lease().tenant_id,
            binding.requested_by_principal_id,
            resource_id,
            input,
        )
        .await?;
        context
            .ensure_lease_current()
            .await
            .map_err(map_jobs_error)?;
        context
            .reserve_resources_for_operations(&[resource_id])
            .await
            .map_err(map_jobs_error)?;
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
                "bridge_port_apply_not_succeeded",
                "The Operations Bridge Port Apply phase did not complete successfully",
            ));
        }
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
            return Ok(json!({
                "operation": MUTATION_KIND,
                "operation_plan_id": plan.input.operation_plan_id,
                "plan_digest": plan.input.plan_digest,
                "apply_run_id": applied.run.id,
                "verify_run_id": verified.run.id,
                "resource_id": resource_id,
                "interface": plan.interface,
                "bridge_interface": plan.bridge_interface,
                "present": plan.present,
                "observed_master_before": plan.observed_master,
                "outcome": "apply_verified",
                "readback_required": false
            }));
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
        .map_err(map_operations_error)?;
        if rolled_back.run.status != "succeeded" || rolled_back.plan.plan.status != "rolled_back" {
            return Err(failed(
                "bridge_port_rollback_not_succeeded",
                "Bridge Port verification failed and Rollback did not completely restore the previous membership and VLAN configuration",
            ));
        }
        Err(JobHandlerError::FailedAfterCompensation(
            JobExecutionError::new(
                "bridge_port_verification_failed_rolled_back",
                "Bridge Port verification failed. The previous Bridge membership and VLAN configuration were restored successfully",
                false,
            ),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::{BridgePortTaskInput, valid_interface_name, validate_task_input};
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn accepts_only_plan_reference_and_sha256_digest() {
        assert!(
            validate_task_input(json!({
                "operation_plan_id": "8f5e3a7c-4e61-4d93-98a3-17c9da7b2e40",
                "plan_digest": "a".repeat(64)
            }))
            .is_ok()
        );
        assert!(
            validate_task_input(json!({
                "operation_plan_id": "8f5e3a7c-4e61-4d93-98a3-17c9da7b2e40",
                "plan_digest": "a".repeat(64),
                "interface": "eth0"
            }))
            .is_err()
        );
        assert!(
            validate_task_input(json!({
                "operation_plan_id": "8f5e3a7c-4e61-4d93-98a3-17c9da7b2e40",
                "plan_digest": "short"
            }))
            .is_err()
        );
    }

    #[test]
    fn accepts_only_bounded_interface_names() {
        assert!(valid_interface_name("eth0"));
        assert!(valid_interface_name("br0.100"));
        assert!(!valid_interface_name(""));
        assert!(!valid_interface_name(".."));
        assert!(!valid_interface_name("eth0;reboot"));
        assert!(!valid_interface_name(&"a".repeat(16)));
    }

    #[test]
    fn task_input_is_typed_and_unknown_fields_are_rejected() {
        let value = json!({
            "operation_plan_id": Uuid::new_v4(),
            "plan_digest": "b".repeat(64)
        });
        let decoded: BridgePortTaskInput = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.plan_digest.len(), 64);
    }
}
