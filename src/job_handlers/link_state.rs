//! Typed WorkPlan handler for Linux interface Link State changes.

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

const MUTATION_KIND: &str = super::RESOURCE_INTERFACE_LINK_STATE_SET_KIND;

#[derive(Clone)]
pub struct LinuxInterfaceLinkStateSetHandler {
    db: DatabaseConnection,
    adapter_bridge: std::sync::Arc<dyn OperationsAdapterBridge>,
}

impl LinuxInterfaceLinkStateSetHandler {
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
struct LinkStateTaskInput {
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

struct ValidatedLinkStatePlan {
    input: LinkStateTaskInput,
    interface: String,
    desired_state: String,
    observed_state: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(dead_code)]
enum CancellationBoundary {
    BeforeResourceReservation,
    BeforeOperationsHandoff,
    AfterApply,
    BeforeRollback,
}

fn should_honor_cancellation(boundary: CancellationBoundary, requested: bool) -> bool {
    match boundary {
        CancellationBoundary::BeforeResourceReservation
        | CancellationBoundary::BeforeOperationsHandoff => requested,
        CancellationBoundary::AfterApply | CancellationBoundary::BeforeRollback => false,
    }
}

fn failed(code: &'static str, message: &'static str) -> JobHandlerError {
    execution_error(code, message, false)
}

fn map_jobs_error(error: JobsError) -> JobHandlerError {
    match error {
        JobsError::Database(_) => failed(
            "link_state_resource_binding_unavailable",
            "Could not validate the WorkPlan Resource binding",
        ),
        _ => map_boundary_error(error),
    }
}

fn map_operations_error(_error: operations::OperationsError) -> JobHandlerError {
    failed(
        "link_state_operations_phase_failed",
        "The approved Link State Operation phase failed; Operations Recovery determines whether the outcome is known",
    )
}

fn validate_task_input(value: JsonValue) -> Result<LinkStateTaskInput, &'static str> {
    let input: LinkStateTaskInput = serde_json::from_value(value)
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

fn validate_link_state_values(interface: &str, state: &str) -> Result<(), &'static str> {
    if interface.is_empty()
        || interface.len() > 15
        || interface == "."
        || interface == ".."
        || !interface
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
    {
        return Err("interface must be a valid Linux interface name");
    }
    if !matches!(state, "up" | "down") {
        return Err("state must be up or down");
    }
    Ok(())
}

fn observed_link_state(
    before_state: &JsonValue,
    interface: &str,
) -> Result<&'static str, &'static str> {
    let interfaces = before_state
        .get("interfaces")
        .and_then(JsonValue::as_array)
        .ok_or("the Preview does not contain an interface observation")?;
    let mut matches = interfaces
        .iter()
        .filter(|item| item.get("name").and_then(JsonValue::as_str) == Some(interface));
    let interface_state = matches
        .next()
        .ok_or("the authorized interface is missing from the Preview observation")?;
    if matches.next().is_some() {
        return Err("the authorized interface is duplicated in the Preview observation");
    }
    let flags = interface_state
        .get("flags")
        .and_then(JsonValue::as_array)
        .ok_or("the authorized interface link flags are missing from the Preview observation")?;
    if flags.iter().any(|flag| flag.as_str().is_none()) {
        return Err("the authorized interface link flags are malformed");
    }
    Ok(if flags.iter().any(|flag| flag.as_str() == Some("UP")) {
        "up"
    } else {
        "down"
    })
}

async fn validate_plan(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    requester_id: Uuid,
    resource_id: Uuid,
    input: LinkStateTaskInput,
) -> Result<ValidatedLinkStatePlan, JobHandlerError> {
    let details = operations::get_plan(db, tenant_id, input.operation_plan_id)
        .await
        .map_err(|_| {
            failed(
                "link_state_operation_plan_unavailable",
                "The referenced Operation Plan is unavailable in this Tenant",
            )
        })?;
    let (interface, desired_state, observed_state) =
        validate_plan_details(&details, tenant_id, requester_id, resource_id, &input)?;

    let authorization_ids: BTreeMap<Uuid, Uuid> =
        serde_json::from_value(details.plan.adapter_authorizations.clone()).map_err(|_| {
            failed(
                "link_state_operation_plan_invalid",
                "The Operation Plan Discovery Authorization mapping is invalid",
            )
        })?;
    if authorization_ids.len() != 1 || !authorization_ids.contains_key(&resource_id) {
        return Err(failed(
            "link_state_discovery_authorization_mismatch",
            "The Link State Plan must use exactly one Discovery Authorization for its sole WorkPlan Resource",
        ));
    }
    let authorization =
        device_discovery::get_authorization(db, tenant_id, authorization_ids[&resource_id])
            .await
            .map_err(|_| {
                failed(
                    "link_state_discovery_authorization_unavailable",
                    "The Link State Plan Discovery Authorization is unavailable",
                )
            })?;
    if authorization.resource_id != resource_id
        || authorization.adapter_id != "linux-native"
        || !authorization.enabled
        || !authorization.read_allowed
        || !authorization.config_change_allowed
    {
        return Err(failed(
            "link_state_discovery_authorization_mismatch",
            "The selected Discovery Authorization does not permit Link State changes on this Resource",
        ));
    }
    let authorized_interface = authorization.target["interface"].as_str().ok_or_else(|| {
        failed(
            "link_state_discovery_authorization_mismatch",
            "The selected Discovery Authorization must identify exactly one interface",
        )
    })?;
    if authorized_interface != interface {
        return Err(failed(
            "link_state_discovery_authorization_mismatch",
            "The Plan interface differs from its approved Discovery Authorization target",
        ));
    }

    Ok(ValidatedLinkStatePlan {
        input,
        interface,
        desired_state,
        observed_state,
    })
}

fn validate_plan_details(
    details: &PlanDetails,
    tenant_id: Uuid,
    requester_id: Uuid,
    resource_id: Uuid,
    input: &LinkStateTaskInput,
) -> Result<(String, String, String), JobHandlerError> {
    let desired = &details.plan.desired_state;
    let interface = desired["interface"]
        .as_str()
        .ok_or_else(|| {
            failed(
                "invalid_link_state_operation_plan",
                "The Operation Plan must contain one explicit interface name",
            )
        })?
        .to_owned();
    let state = desired["state"]
        .as_str()
        .ok_or_else(|| {
            failed(
                "invalid_link_state_operation_plan",
                "The Operation Plan must contain an explicit UP or DOWN state",
            )
        })?
        .to_owned();
    validate_link_state_values(&interface, &state).map_err(|_| {
        failed(
            "invalid_link_state_operation_plan",
            "The Operation Plan interface or Link State value is outside the supported schema",
        )
    })?;

    let desired_keys_valid = desired.as_object().is_some_and(|object| {
        object.len() == 3
            && object
                .keys()
                .all(|key| ["action", "interface", "state"].contains(&key.as_str()))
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
    let management_risk = state == "down";
    let risk_level = if management_risk { "critical" } else { "high" };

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
        || details.plan.management_connection_risk != management_risk
        || details.plan.risk_level != risk_level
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
        || details.steps[0].management_connection_risk != management_risk
        || !desired_keys_valid
        || desired["action"] != "set_link_state"
    {
        return Err(failed(
            "link_state_operation_plan_rejected",
            "The Plan must be current, approved for this requester and Resource, and contain one rollback-capable Linux Link State operation",
        ));
    }

    let before_state = details.steps[0].before_state.as_ref().ok_or_else(|| {
        failed(
            "link_state_observed_state_missing",
            "The Link State Preview must contain the pre-change interface observation",
        )
    })?;
    let observed = observed_link_state(before_state, &interface).map_err(|_| failed(
        "link_state_observed_state_invalid",
        "The Link State Preview must identify the authorized interface exactly once and include its link flags",
    ))?.to_owned();
    if observed == state {
        return Err(failed(
            "link_state_no_change_required",
            "The observed interface Link State already matches the approved Desired State",
        ));
    }
    Ok((interface, state, observed))
}

#[async_trait]
impl JobHandler for LinuxInterfaceLinkStateSetHandler {
    async fn execute(
        &self,
        context: JobContext,
        payload: JsonValue,
    ) -> Result<JsonValue, JobHandlerError> {
        let job_payload: WorkPlanJobPayload = serde_json::from_value(payload).map_err(|_| {
            failed(
                "invalid_link_state_workplan_job_payload",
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
            "link_state_task_binding_unavailable",
            "Could not load the WorkPlan Task execution binding",
        ))?
        .ok_or_else(|| failed(
            "link_state_task_binding_not_found",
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
                "link_state_task_execution_binding_changed",
                "The WorkPlan Task no longer matches this Link State Job execution",
            ));
        }

        let input = validate_task_input(binding.task_payload).map_err(|_| {
            failed(
                "invalid_link_state_task_input",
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
            "link_state_task_resource_targets_unavailable",
            "Could not load the WorkPlan Resource targets",
        ))?;
        if targets.len() != 1 {
            return Err(failed(
                "link_state_task_resource_target_count_rejected",
                "The Link State Job requires exactly one WorkPlan Resource target",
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

        if should_honor_cancellation(
            CancellationBoundary::BeforeResourceReservation,
            context.is_cancelled(),
        ) {
            return Err(JobHandlerError::Cancelled {
                reason: "Link State operation was cancelled before Resource reservation".into(),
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
            CancellationBoundary::BeforeOperationsHandoff,
            context.is_cancelled(),
        ) {
            return Err(JobHandlerError::Cancelled {
                reason: "Link State operation was cancelled before Operations handoff".into(),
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
                "link_state_apply_not_succeeded",
                "The Operations Link State Apply phase did not complete successfully",
            ));
        }

        // The Core invokes the enrolled Device Agent over its protected local
        // Unix socket, so interface state does not sever that command channel.
        // DOWN can still interrupt remote operator access, hence its Plan must
        // retain the critical management-connection risk and second approval.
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
                "observed_state_before": plan.observed_state,
                "desired_state": plan.desired_state,
                "outcome": "apply_verified",
                "readback_required": false
            }));
        }

        // A completed Verify mismatch is known. Restore the saved pre-change
        // state. Uncertain Apply / Rollback remains Indeterminate and cannot
        // be automatically replayed by this NonReplayable Job kind.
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
                "link_state_rollback_not_succeeded",
                "Link State verification failed and the compensating Rollback did not complete successfully",
            ));
        }

        Err(JobHandlerError::FailedAfterCompensation(
            JobExecutionError::new(
                "link_state_verification_failed_rolled_back",
                "Link State verification failed. The saved pre-change state was restored successfully",
                false,
            ),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CancellationBoundary, LinkStateTaskInput, observed_link_state, should_honor_cancellation,
        validate_link_state_values, validate_plan_details, validate_task_input,
    };
    use chrono::{Duration, Utc};
    use serde_json::json;
    use uuid::Uuid;

    fn approved_plan(
        desired_state: &str,
        observed_state: &str,
    ) -> (
        crate::operations::PlanDetails,
        LinkStateTaskInput,
        Uuid,
        Uuid,
        Uuid,
    ) {
        let tenant_id = Uuid::new_v4();
        let requester_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        let approver_id = Uuid::new_v4();
        let plan_id = Uuid::new_v4();
        let preview_id = Uuid::new_v4();
        let digest = "a".repeat(64);
        let now = Utc::now();
        let expires_at = now + Duration::minutes(10);
        let management_connection_risk = desired_state == "down";
        let desired = json!({
            "action": "set_link_state",
            "interface": "marron0",
            "state": desired_state
        });
        let plan = crate::operations::OperationPlan {
            id: plan_id,
            tenant_id,
            title: "Isolated Link State test".into(),
            operation: "configure-interface".into(),
            adapter_id: "linux-native".into(),
            status: "approved".into(),
            requested_by_principal_id: requester_id,
            desired_state: desired.clone(),
            reconciliation_id: None,
            reconciliation_binding: None,
            adapter_authorizations: json!({}),
            adapter_preview: json!({}),
            capabilities: json!([]),
            validation: json!([{"passed": true}]),
            impact: json!([]),
            preconditions: json!({}),
            plan_digest: Some(digest.clone()),
            preview_id: Some(preview_id),
            preview_revision: 4,
            risk_level: if management_connection_risk {
                "critical"
            } else {
                "high"
            }
            .into(),
            backup_supported: true,
            rollback_supported: true,
            management_connection_risk,
            approval_required: true,
            last_error: None,
            created_at: now,
            updated_at: now,
            expires_at: Some(expires_at),
        };
        let step = crate::operations::PlanStep {
            id: Uuid::new_v4(),
            ordinal: 1,
            resource_id: Some(resource_id),
            capability: "config.validate".into(),
            action: "configure-interface".into(),
            description: "Validate one Link State transition".into(),
            before_state: Some(json!({
                "interfaces": [{
                    "name": "marron0",
                    "flags": if observed_state == "up" { json!(["BROADCAST", "UP"]) } else { json!(["BROADCAST"]) }
                }]
            })),
            desired_state: desired,
            rollback_supported: true,
            management_connection_risk,
            status: "planned".into(),
            last_result: json!({}),
        };
        let approval = crate::operations::PlanApproval {
            id: Uuid::new_v4(),
            approver_principal_id: approver_id,
            plan_digest: digest.clone(),
            preview_id,
            preview_revision: 4,
            expires_at,
            invalidated_at: None,
            invalidation_reason: None,
            currently_valid: true,
            decision: "approved".into(),
            comment: Some("Approved in isolated unit test".into()),
            created_at: now,
        };
        (
            crate::operations::PlanDetails {
                plan,
                resource_ids: vec![resource_id],
                steps: vec![step],
                approvals: vec![approval],
                runs: vec![],
                warnings: vec![],
            },
            LinkStateTaskInput {
                operation_plan_id: plan_id,
                plan_digest: digest,
            },
            tenant_id,
            requester_id,
            resource_id,
        )
    }

    #[test]
    fn accepts_only_a_plan_reference_and_sha256_digest() {
        let valid = validate_task_input(json!({
            "operation_plan_id": "8f5e3a7c-4e61-4d93-98a3-17c9da7b2e40",
            "plan_digest": "a".repeat(64)
        }))
        .expect("valid Task input");
        assert_eq!(valid.plan_digest, "a".repeat(64));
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
    fn accepts_only_bounded_interface_names_and_up_down_states() {
        assert_eq!(validate_link_state_values("eth0", "up"), Ok(()));
        assert_eq!(validate_link_state_values("br0.100", "down"), Ok(()));
        assert!(validate_link_state_values("", "up").is_err());
        assert!(validate_link_state_values(".", "up").is_err());
        assert!(validate_link_state_values("..", "up").is_err());
        assert!(validate_link_state_values("eth0;reboot", "down").is_err());
        assert!(validate_link_state_values("a".repeat(16).as_str(), "up").is_err());
        assert!(validate_link_state_values("eth0", "disabled").is_err());
    }

    #[test]
    fn reads_one_exact_interface_and_requires_link_flags() {
        let up = json!({"interfaces":[{"name":"eth0","flags":["BROADCAST","UP"]}]});
        let down = json!({"interfaces":[{"name":"eth0","flags":["BROADCAST"]}]});
        assert_eq!(observed_link_state(&up, "eth0"), Ok("up"));
        assert_eq!(observed_link_state(&down, "eth0"), Ok("down"));
        assert!(observed_link_state(&up, "eth1").is_err());
        assert!(
            observed_link_state(
                &json!({"interfaces":[
                    {"name":"eth0","flags":["UP"]},
                    {"name":"eth0","flags":["BROADCAST"]}
                ]}),
                "eth0"
            )
            .is_err()
        );
        assert!(observed_link_state(&json!({"interfaces":[{"name":"eth0"}]}), "eth0").is_err());
    }

    #[test]
    fn requires_current_digest_preview_approval_and_critical_down_risk() {
        let (details, input, tenant_id, requester_id, resource_id) = approved_plan("down", "up");
        assert_eq!(
            validate_plan_details(&details, tenant_id, requester_id, resource_id, &input)
                .expect("approved DOWN Plan"),
            ("marron0".into(), "down".into(), "up".into())
        );

        let mut stale_digest = input.clone();
        stale_digest.plan_digest = "b".repeat(64);
        assert!(
            validate_plan_details(
                &details,
                tenant_id,
                requester_id,
                resource_id,
                &stale_digest
            )
            .is_err()
        );

        let mut same_requester_approval = details.clone();
        same_requester_approval.approvals[0].approver_principal_id = requester_id;
        assert!(
            validate_plan_details(
                &same_requester_approval,
                tenant_id,
                requester_id,
                resource_id,
                &input
            )
            .is_err()
        );

        let mut stale_approval = details.clone();
        stale_approval.approvals[0].currently_valid = false;
        assert!(
            validate_plan_details(
                &stale_approval,
                tenant_id,
                requester_id,
                resource_id,
                &input
            )
            .is_err()
        );

        let mut wrong_risk = details.clone();
        wrong_risk.plan.risk_level = "high".into();
        assert!(
            validate_plan_details(&wrong_risk, tenant_id, requester_id, resource_id, &input)
                .is_err()
        );

        let mut no_rollback = details.clone();
        no_rollback.steps[0].rollback_supported = false;
        assert!(
            validate_plan_details(&no_rollback, tenant_id, requester_id, resource_id, &input)
                .is_err()
        );

        let (no_change, no_change_input, tenant_id, requester_id, resource_id) =
            approved_plan("up", "up");
        assert!(
            validate_plan_details(
                &no_change,
                tenant_id,
                requester_id,
                resource_id,
                &no_change_input
            )
            .is_err()
        );
    }

    #[test]
    fn cancellation_is_ignored_after_apply_starts() {
        assert!(should_honor_cancellation(
            CancellationBoundary::BeforeResourceReservation,
            true
        ));
        assert!(should_honor_cancellation(
            CancellationBoundary::BeforeOperationsHandoff,
            true
        ));
        assert!(!should_honor_cancellation(
            CancellationBoundary::AfterApply,
            true
        ));
        assert!(!should_honor_cancellation(
            CancellationBoundary::BeforeRollback,
            true
        ));
    }
}
