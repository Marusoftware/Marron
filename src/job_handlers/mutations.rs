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

struct ValidatedMtuPlan {
    input: MtuTaskInput,
    interface: String,
    mtu: u64,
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
    input: MtuTaskInput,
) -> Result<ValidatedMtuPlan, JobHandlerError> {
    let details = operations::get_plan(db, tenant_id, input.operation_plan_id)
        .await
        .map_err(|_| {
            failed(
                "mtu_operation_plan_unavailable",
                "The referenced Operation Plan is unavailable in this Tenant",
            )
        })?;
    validate_plan_details(&details, tenant_id, requester_id, resource_id, &input)?;

    let desired = &details.plan.desired_state;
    let mtu = desired["mtu"].as_u64().ok_or_else(|| {
        failed(
            "invalid_mtu_operation_plan",
            "The Operation Plan must contain an integer MTU value",
        )
    })?;

    let authorization_ids: BTreeMap<Uuid, Uuid> =
        serde_json::from_value(details.plan.adapter_authorizations.clone()).map_err(|_| {
            failed(
                "invalid_mtu_operation_plan",
                "The Operation Plan Discovery Authorization mapping is invalid",
            )
        })?;
    if authorization_ids.len() != 1 || !authorization_ids.contains_key(&resource_id) {
        return Err(failed(
            "mtu_discovery_authorization_mismatch",
            "The MTU Plan must use exactly one Discovery Authorization for its sole WorkPlan Resource",
        ));
    }
    let authorization_id = authorization_ids[&resource_id];
    let authorization = device_discovery::get_authorization(db, tenant_id, authorization_id)
        .await
        .map_err(|_| {
            failed(
                "mtu_discovery_authorization_unavailable",
                "The MTU Plan Discovery Authorization is unavailable",
            )
        })?;
    if authorization.resource_id != resource_id
        || authorization.adapter_id != "linux-native"
        || !authorization.enabled
        || !authorization.read_allowed
        || !authorization.config_change_allowed
    {
        return Err(failed(
            "mtu_discovery_authorization_mismatch",
            "The selected Discovery Authorization does not permit MTU changes on this Resource",
        ));
    }
    let interface = authorization.target["interface"]
        .as_str()
        .ok_or_else(|| {
            failed(
                "mtu_discovery_authorization_mismatch",
                "The selected Discovery Authorization must identify one interface",
            )
        })?
        .to_owned();
    if desired
        .get("interface")
        .and_then(JsonValue::as_str)
        .is_some_and(|planned| planned != interface)
    {
        return Err(failed(
            "mtu_discovery_authorization_mismatch",
            "The Plan interface differs from its approved Discovery Authorization target",
        ));
    }

    validate_mtu_values(&interface, mtu).map_err(|_| {
        failed(
            "invalid_mtu_operation_plan",
            "The Operation Plan interface or MTU value is outside the supported schema",
        )
    })?;

    Ok(ValidatedMtuPlan {
        input,
        interface,
        mtu,
    })
}

fn validate_plan_details(
    details: &PlanDetails,
    tenant_id: Uuid,
    requester_id: Uuid,
    resource_id: Uuid,
    input: &MtuTaskInput,
) -> Result<(), JobHandlerError> {
    let desired = &details.plan.desired_state;
    let allowed_desired_keys = ["action", "interface", "mtu"];
    let desired_keys_valid = desired.as_object().is_some_and(|object| {
        object.len() >= 2
            && object
                .keys()
                .all(|key| allowed_desired_keys.contains(&key.as_str()))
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
        || desired["action"] != "set_mtu"
        || desired["mtu"].as_u64().is_none()
    {
        return Err(failed(
            "mtu_operation_plan_rejected",
            "The Plan must be current, approved for this requester and Resource, and contain one rollback-capable Linux MTU operation",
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
            || binding.task_kind != MUTATION_KIND
            || binding.task_type != "automated"
            || binding.task_status != "running"
            || binding.work_plan_status != "in_progress"
        {
            return Err(failed(
                "mtu_task_execution_binding_changed",
                "The WorkPlan Task no longer matches this MTU Job execution",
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
                "operation": MUTATION_KIND,
                "operation_plan_id": plan.input.operation_plan_id,
                "plan_digest": plan.input.plan_digest,
                "apply_run_id": applied.run.id,
                "verify_run_id": verified.run.id,
                "resource_id": resource_id,
                "interface": plan.interface,
                "mtu": plan.mtu,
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

#[cfg(test)]
mod tests {
    use super::{MtuCancellationBoundary, should_honor_cancellation};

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
}
