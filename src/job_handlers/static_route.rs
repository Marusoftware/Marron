//! Non-replayable WorkPlan handler for approved IPv4 / IPv6 static route changes.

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
    static_route::StaticRoutePlan,
};

use super::{execution_error, fetch_all, fetch_one, map_boundary_error};

const MUTATION_KIND: &str = super::RESOURCE_STATIC_ROUTE_MUTATE_KIND;

#[derive(Clone)]
pub struct LinuxStaticRouteMutationHandler {
    db: DatabaseConnection,
    adapter_bridge: std::sync::Arc<dyn OperationsAdapterBridge>,
}

impl LinuxStaticRouteMutationHandler {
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
struct StaticRouteTaskInput {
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

struct ValidatedStaticRoutePlan {
    input: StaticRouteTaskInput,
    route: StaticRoutePlan,
}

fn failed(code: &'static str, message: &'static str) -> JobHandlerError {
    execution_error(code, message, false)
}

fn map_jobs_error(error: JobsError) -> JobHandlerError {
    match error {
        JobsError::Database(_) => failed(
            "static_route_resource_binding_unavailable",
            "Could not validate the WorkPlan Resource binding",
        ),
        _ => map_boundary_error(error),
    }
}

fn map_operations_error(_error: operations::OperationsError) -> JobHandlerError {
    failed(
        "static_route_operations_phase_failed",
        "The approved Static Route Operation phase failed. Operations Recovery determines whether its outcome is known",
    )
}

fn validate_task_input(value: JsonValue) -> Result<StaticRouteTaskInput, &'static str> {
    let input: StaticRouteTaskInput = serde_json::from_value(value)
        .map_err(|_| "task_payload must contain only operation_plan_id and plan_digest")?;
    if input.operation_plan_id.is_nil()
        || input.plan_digest.len() != 64
        || !input
            .plan_digest
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err("operation_plan_id and a 64-character hexadecimal plan_digest are required");
    }
    Ok(input)
}

fn validate_plan_details(
    details: &PlanDetails,
    tenant_id: Uuid,
    requester_id: Uuid,
    resource_id: Uuid,
    input: &StaticRouteTaskInput,
) -> Result<StaticRoutePlan, JobHandlerError> {
    let route = StaticRoutePlan::parse(&details.plan.desired_state).map_err(|_| {
        failed(
            "invalid_static_route_operation_plan",
            "The Operation Plan does not match the typed Static Route schema",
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
        || !details.steps[0].management_connection_risk
        || details.steps[0].desired_state != details.plan.desired_state
    {
        return Err(failed(
            "static_route_operation_plan_rejected",
            "The Static Route Plan must be current, critically risk-approved by another Principal, and rollback-capable for this Resource",
        ));
    }
    Ok(route)
}

async fn validate_plan(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    requester_id: Uuid,
    resource_id: Uuid,
    input: StaticRouteTaskInput,
) -> Result<ValidatedStaticRoutePlan, JobHandlerError> {
    let details = operations::get_plan(db, tenant_id, input.operation_plan_id)
        .await
        .map_err(|_| {
            failed(
                "static_route_operation_plan_unavailable",
                "The referenced Static Route Operation Plan is unavailable in this Tenant",
            )
        })?;
    let route = validate_plan_details(&details, tenant_id, requester_id, resource_id, &input)?;
    let authorization_ids: BTreeMap<Uuid, Uuid> =
        serde_json::from_value(details.plan.adapter_authorizations.clone()).map_err(|_| {
            failed(
                "static_route_discovery_authorization_mismatch",
                "The Static Route Plan Discovery Authorization mapping is invalid",
            )
        })?;
    if authorization_ids.len() != 1 || !authorization_ids.contains_key(&resource_id) {
        return Err(failed(
            "static_route_discovery_authorization_mismatch",
            "The Static Route Plan must use exactly one Discovery Authorization for its sole Resource",
        ));
    }
    let authorization =
        device_discovery::get_authorization(db, tenant_id, authorization_ids[&resource_id])
            .await
            .map_err(|_| {
                failed(
                    "static_route_discovery_authorization_unavailable",
                    "The Static Route Plan Discovery Authorization is unavailable",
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
            != Some(route.interface.as_str())
    {
        return Err(failed(
            "static_route_discovery_authorization_mismatch",
            "The selected Discovery Authorization does not permit Static Route changes on this Resource and output Interface",
        ));
    }
    Ok(ValidatedStaticRoutePlan { input, route })
}

fn verify_requires_rollback(status: &str, result: &JsonValue) -> bool {
    status == "failed"
        && result.get("verified").and_then(JsonValue::as_bool) == Some(false)
        && result
            .get("steps")
            .and_then(JsonValue::as_array)
            .is_some_and(|steps| {
                steps.len() == 1
                    && steps[0].get("status").and_then(JsonValue::as_str) == Some("failed")
                    && steps[0]
                        .get("result")
                        .and_then(|value| value.get("verification"))
                        .and_then(JsonValue::as_str)
                        == Some("mismatch")
                    && steps[0].get("error").is_none_or(JsonValue::is_null)
            })
}

#[async_trait]
impl JobHandler for LinuxStaticRouteMutationHandler {
    async fn execute(
        &self,
        context: JobContext,
        payload: JsonValue,
    ) -> Result<JsonValue, JobHandlerError> {
        let job_payload: WorkPlanJobPayload = serde_json::from_value(payload).map_err(|_| {
            failed(
                "invalid_static_route_workplan_job_payload",
                "The Static Route WorkPlan Job execution payload is invalid",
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
                "static_route_task_binding_unavailable",
                "Could not load the Static Route WorkPlan Task execution binding",
            )
        })?
        .ok_or_else(|| {
            failed(
                "static_route_task_binding_not_found",
                "The Job is not linked to a Static Route WorkPlan Task in this Tenant",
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
                "static_route_task_execution_binding_changed",
                "The WorkPlan Task no longer matches this Static Route Job execution",
            ));
        }
        let input = validate_task_input(binding.task_payload).map_err(|_| {
            failed(
                "invalid_static_route_task_input",
                "The Static Route Task payload must contain only an Operation Plan ID and Plan digest",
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
                "static_route_task_resource_targets_unavailable",
                "Could not load the Static Route WorkPlan Resource targets",
            )
        })?;
        if targets.len() != 1 {
            return Err(failed(
                "static_route_task_resource_target_count_rejected",
                "A Static Route Job requires exactly one WorkPlan Resource target",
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

        if context.is_cancelled() {
            return Err(JobHandlerError::Cancelled {
                reason: "Static Route operation was cancelled before Resource reservation".into(),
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
                reason: "Static Route operation was cancelled before Operations handoff".into(),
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
                "static_route_apply_not_succeeded",
                "The Static Route Operations Apply phase did not complete successfully",
            ));
        }

        // Once Apply has crossed the external boundary, cancellation cannot
        // skip Verify or the approved compensation of a known mismatch.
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
                "action": plan.route.action,
                "interface": plan.route.interface,
                "destination": plan.route.destination,
                "gateway": plan.route.gateway,
                "metric": plan.route.metric,
                "table": plan.route.table,
                "outcome": "apply_verified",
                "configuration_persistence": {
                    "supported": false,
                    "scope": "runtime_only",
                    "backend": "iproute2"
                }
            }));
        }
        if !verify_requires_rollback(&verified.run.status, &verified.run.result) {
            return Err(failed(
                "static_route_verify_outcome_indeterminate",
                "Static Route Verify did not produce a known mismatch. Automatic Rollback is blocked until Operations Recovery establishes the outcome",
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
        .map_err(map_operations_error)?;
        if rolled_back.run.status != "succeeded" || rolled_back.plan.plan.status != "rolled_back" {
            return Err(failed(
                "static_route_rollback_not_succeeded",
                "Static Route verification failed and the compensating Rollback did not complete successfully",
            ));
        }
        Err(JobHandlerError::FailedAfterCompensation(
            JobExecutionError::new(
                "static_route_verification_failed_rolled_back",
                "Static Route verification failed. The saved pre-change route state was restored successfully",
                false,
            ),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        StaticRouteTaskInput, validate_plan_details, validate_task_input, verify_requires_rollback,
    };
    use chrono::{Duration, Utc};
    use serde_json::json;
    use uuid::Uuid;

    fn approved_plan() -> (
        crate::operations::PlanDetails,
        StaticRouteTaskInput,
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
        let digest = "b".repeat(64);
        let now = Utc::now();
        let expires_at = now + Duration::minutes(10);
        let desired = json!({
            "action":"add_static_route",
            "interface":"eth0",
            "destination":"192.0.2.0/24",
            "gateway":"198.51.100.1",
            "metric":100,
            "table":254,
            "vrf_id":null,
            "destination_prefix_id":Uuid::new_v4(),
            "gateway_prefix_id":Uuid::new_v4(),
            "gateway_scope_interface":null
        });
        let plan = crate::operations::OperationPlan {
            id: plan_id,
            tenant_id,
            title: "Static Route isolated test".into(),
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
            validation: json!([{"passed":true}]),
            impact: json!([]),
            preconditions: json!({}),
            plan_digest: Some(digest.clone()),
            preview_id: Some(preview_id),
            preview_revision: 2,
            risk_level: "critical".into(),
            backup_supported: true,
            rollback_supported: true,
            management_connection_risk: true,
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
            description: "Validate one Static Route operation".into(),
            before_state: Some(json!({"routes":[]})),
            desired_state: desired,
            rollback_supported: true,
            management_connection_risk: true,
            status: "planned".into(),
            last_result: json!({}),
        };
        let approval = crate::operations::PlanApproval {
            id: Uuid::new_v4(),
            approver_principal_id: approver_id,
            plan_digest: digest.clone(),
            preview_id,
            preview_revision: 2,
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
            StaticRouteTaskInput {
                operation_plan_id: plan_id,
                plan_digest: digest,
            },
            tenant_id,
            requester_id,
            resource_id,
        )
    }

    #[test]
    fn accepts_only_operation_plan_identity_and_digest() {
        assert!(
            validate_task_input(json!({
                "operation_plan_id":Uuid::new_v4(),"plan_digest":"a".repeat(64)
            }))
            .is_ok()
        );
        assert!(
            validate_task_input(json!({
                "operation_plan_id":Uuid::new_v4(),"plan_digest":"short","interface":"eth0"
            }))
            .is_err()
        );
    }

    #[test]
    fn requires_critical_second_principal_approval_and_rollback() {
        let (details, input, tenant, requester, resource) = approved_plan();
        assert!(validate_plan_details(&details, tenant, requester, resource, &input).is_ok());
        let mut unsafe_plan = details.clone();
        unsafe_plan.plan.management_connection_risk = false;
        assert!(validate_plan_details(&unsafe_plan, tenant, requester, resource, &input).is_err());
        let mut no_rollback = details.clone();
        no_rollback.plan.rollback_supported = false;
        assert!(validate_plan_details(&no_rollback, tenant, requester, resource, &input).is_err());
        let mut same_approver = details.clone();
        same_approver.approvals[0].approver_principal_id = requester;
        assert!(
            validate_plan_details(&same_approver, tenant, requester, resource, &input).is_err()
        );
    }

    #[test]
    fn only_known_verify_failure_allows_automatic_compensation() {
        let known_mismatch = json!({
            "verified":false,
            "steps":[{
                "status":"failed",
                "result":{"verification":"mismatch"},
                "error":null
            }]
        });
        assert!(verify_requires_rollback("failed", &known_mismatch));

        let read_failure = json!({
            "verified":false,
            "steps":[{
                "status":"failed",
                "result":{},
                "error":"Verification failed for Resource: iproute2 unavailable"
            }]
        });
        assert!(!verify_requires_rollback("failed", &read_failure));
        let unknown_failure = json!({"verified":false,"steps":[{"status":"failed","result":{}}]});
        assert!(!verify_requires_rollback("failed", &unknown_failure));

        for status in [
            "succeeded",
            "indeterminate",
            "running",
            "verification_failed",
        ] {
            assert!(!verify_requires_rollback(status, &known_mismatch));
        }
    }
}
