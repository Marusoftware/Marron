//! Production Job handlers registered by Marron Core.
//!
//! The first handler deliberately performs one read-only operation against
//! one WorkPlan Resource. State-changing work remains on the Operations
//! Plan / Preview / Approval / Apply path until that path can share its
//! Resource lock lifecycle with Job leases without weakening either guard.

use std::collections::BTreeMap;

use async_trait::async_trait;
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseConnection, FromQueryResult, Statement, Value,
};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use uuid::Uuid;

use crate::{
    device_discovery,
    jobs::{JobContext, JobExecutionError, JobHandler, JobHandlerError, JobRetrySafety, JobsError},
    operations::adapter::{AdapterError, OperationsAdapterBridge},
};

pub const RESOURCE_STATE_COLLECT_KIND: &str = "resource.state.collect";
const MAX_TARGET_BYTES: usize = 16 * 1024;
const MAX_JOB_RESULT_BYTES: usize = 64 * 1024;

#[derive(Clone)]
pub struct ResourceStateCollectHandler {
    db: DatabaseConnection,
    adapter_bridge: std::sync::Arc<dyn OperationsAdapterBridge>,
}

impl ResourceStateCollectHandler {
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
struct StateCollectInput {
    adapter_id: String,
    #[serde(default)]
    authorization_id: Option<Uuid>,
    target: JsonValue,
}

#[derive(FromQueryResult)]
struct TaskExecutionBinding {
    work_plan_id: Uuid,
    task_id: Uuid,
    execution_number: i32,
    task_type: String,
    task_kind: String,
    task_status: String,
    task_payload: JsonValue,
    work_plan_status: String,
}

#[derive(FromQueryResult)]
struct ResourceTarget {
    resource_id: Uuid,
}

fn statement(sql: &str, values: Vec<Value>) -> Statement {
    Statement::from_sql_and_values(DatabaseBackend::Postgres, sql, values)
}

async fn fetch_one<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Option<T>, sea_orm::DbErr> {
    db.query_one_raw(statement(sql, values))
        .await?
        .as_ref()
        .map(|row| T::from_query_result(row, ""))
        .transpose()
}

async fn fetch_all<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Vec<T>, sea_orm::DbErr> {
    db.query_all_raw(statement(sql, values))
        .await?
        .iter()
        .map(|row| T::from_query_result(row, ""))
        .collect()
}

fn execution_error(code: &'static str, message: &'static str, retryable: bool) -> JobHandlerError {
    JobHandlerError::Failed(JobExecutionError::new(code, message, retryable))
}

fn map_boundary_error(error: JobsError) -> JobHandlerError {
    match error {
        JobsError::Database(_) => execution_error(
            "execution_guard_database_error",
            "Could not validate the Job execution boundary",
            true,
        ),
        JobsError::LeaseLost => execution_error(
            "job_lease_lost",
            "The Job lease is no longer current",
            false,
        ),
        JobsError::PermissionDenied => execution_error(
            "policy_denied",
            "Policy denied this Resource operation",
            false,
        ),
        JobsError::ResourceProtected(_, _) => execution_error(
            "resource_protected",
            "Effective Protection denied this Resource operation",
            false,
        ),
        JobsError::Invalid(_) => execution_error(
            "resource_execution_guard_rejected",
            "The Resource execution guard rejected this operation",
            false,
        ),
        _ => execution_error(
            "resource_execution_guard_failed",
            "The Resource execution guard could not authorize this operation",
            false,
        ),
    }
}

fn validate_state_collect_input(value: JsonValue) -> Result<StateCollectInput, &'static str> {
    let input: StateCollectInput = serde_json::from_value(value).map_err(
        |_| "task_payload must contain adapter_id, target, and an optional authorization_id",
    )?;

    if input.adapter_id.is_empty()
        || input.adapter_id.len() > 100
        || !input.adapter_id.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._-".contains(&byte)
        })
        || !input.adapter_id.as_bytes()[0].is_ascii_lowercase()
    {
        return Err("adapter_id must be a bounded lowercase Adapter identifier");
    }
    if !input.target.is_object() {
        return Err("target must be a JSON object");
    }
    let encoded = serde_json::to_vec(&input.target).map_err(|_| "target cannot be serialized")?;
    if encoded.len() > MAX_TARGET_BYTES {
        return Err("target exceeds the 16 KiB limit");
    }
    if input.target.as_object().is_some_and(|target| {
        target.contains_key("tenant_id") || target.contains_key("resource_id")
    }) {
        return Err("tenant_id and resource_id are bound by the WorkPlan Resource target");
    }
    if contains_sensitive_key(&input.target) {
        return Err("target must not contain credentials or secret material");
    }
    Ok(input)
}

fn contains_sensitive_key(value: &JsonValue) -> bool {
    match value {
        JsonValue::Object(object) => object.iter().any(|(key, child)| {
            let normalized = key
                .chars()
                .filter(|character| character.is_ascii_alphanumeric())
                .flat_map(char::to_lowercase)
                .collect::<String>();
            [
                "password",
                "passwd",
                "passphrase",
                "secret",
                "token",
                "credential",
                "privatekey",
                "accesskey",
                "apikey",
                "clientsecret",
                "community",
                "authorization",
            ]
            .iter()
            .any(|needle| normalized.contains(needle))
                || contains_sensitive_key(child)
        }),
        JsonValue::Array(items) => items.iter().any(contains_sensitive_key),
        _ => false,
    }
}

fn map_adapter_error(error: AdapterError) -> JobHandlerError {
    match error {
        AdapterError::Unavailable(_) => execution_error(
            "adapter_unavailable",
            "The requested Adapter is unavailable",
            false,
        ),
        AdapterError::Unsupported(_) => execution_error(
            "adapter_operation_unsupported",
            "The requested Adapter does not support state collection",
            false,
        ),
        // This handler is read-only and is registered as idempotent, so a
        // transient device-read failure can be retried without replaying a
        // configuration change or any other external side effect.
        AdapterError::Failed(_) => execution_error(
            "adapter_state_collection_failed",
            "The Adapter could not collect Resource state",
            true,
        ),
    }
}

#[async_trait]
impl JobHandler for ResourceStateCollectHandler {
    async fn execute(
        &self,
        context: JobContext,
        payload: JsonValue,
    ) -> Result<JsonValue, JobHandlerError> {
        let job_payload: WorkPlanJobPayload = serde_json::from_value(payload).map_err(|_| {
            execution_error(
                "invalid_workplan_job_payload",
                "The WorkPlan Job payload is invalid",
                false,
            )
        })?;

        let binding: TaskExecutionBinding = fetch_one(
            &self.db,
            "SELECT link.work_plan_id,link.task_id,link.execution_number,task.task_type,task.task_kind,task.status AS task_status,task.task_payload,plan.status AS work_plan_status \
             FROM work_plan_task_jobs link \
             JOIN work_plan_tasks task ON task.tenant_id=link.tenant_id AND task.work_plan_id=link.work_plan_id AND task.id=link.task_id \
             JOIN work_plans plan ON plan.tenant_id=link.tenant_id AND plan.id=link.work_plan_id \
             WHERE link.tenant_id=$1 AND link.job_id=$2",
            vec![context.lease().tenant_id.into(), context.lease().job_id.into()],
        )
        .await
        .map_err(|_| {
            execution_error(
                "task_binding_read_failed",
                "Could not load the Task execution binding",
                true,
            )
        })?
        .ok_or_else(|| {
            execution_error(
                "task_binding_not_found",
                "The Job is not linked to a WorkPlan Task in this Tenant",
                false,
            )
        })?;

        if binding.work_plan_id != job_payload.work_plan_id
            || binding.task_id != job_payload.task_id
            || binding.execution_number != job_payload.execution_number
            || binding.task_payload != job_payload.task_payload
            || binding.task_kind != RESOURCE_STATE_COLLECT_KIND
            || binding.task_type != "automated"
            || binding.task_status != "running"
            || binding.work_plan_status != "in_progress"
        {
            return Err(execution_error(
                "task_execution_binding_changed",
                "The WorkPlan Task no longer matches this Job execution",
                false,
            ));
        }

        let input = validate_state_collect_input(binding.task_payload).map_err(|_| {
            execution_error(
                "invalid_state_collection_input",
                "The Task payload is invalid for resource.state.collect",
                false,
            )
        })?;
        let targets: Vec<ResourceTarget> = fetch_all(
            &self.db,
            "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
            vec![context.lease().tenant_id.into(), binding.work_plan_id.into()],
        )
        .await
        .map_err(|_| {
            execution_error(
                "task_resource_targets_read_failed",
                "Could not load WorkPlan Resource targets",
                true,
            )
        })?;
        if targets.len() != 1 {
            return Err(execution_error(
                "unsupported_resource_target_count",
                "resource.state.collect currently requires exactly one WorkPlan Resource target",
                false,
            ));
        }
        let resource_id = targets[0].resource_id;

        let mut authorization_ids = BTreeMap::new();
        let mut authorization_targets = BTreeMap::new();
        if let Some(authorization_id) = input.authorization_id {
            let authorization = device_discovery::get_authorization(
                &self.db,
                context.lease().tenant_id,
                authorization_id,
            )
            .await
            .map_err(|_| {
                execution_error(
                    "discovery_authorization_unavailable",
                    "The Discovery authorization is unavailable in this Tenant",
                    false,
                )
            })?;
            if authorization.resource_id != resource_id
                || authorization.adapter_id != input.adapter_id
                || !authorization.enabled
                || !authorization.read_allowed
            {
                return Err(execution_error(
                    "discovery_authorization_mismatch",
                    "The Discovery authorization does not permit this Adapter and Resource read",
                    false,
                ));
            }
            authorization_ids.insert(resource_id, authorization_id);
            authorization_targets.insert(resource_id, authorization.target);
        }

        if context.is_cancelled() {
            return Err(JobHandlerError::Cancelled {
                reason: "state collection was cancelled before execution".into(),
            });
        }
        context
            .ensure_lease_current()
            .await
            .map_err(map_boundary_error)?;
        context
            .begin_external_operation_for_resources(&[resource_id])
            .await
            .map_err(map_boundary_error)?;

        if context.is_cancelled() {
            return Err(JobHandlerError::Cancelled {
                reason: "state collection was cancelled before the Adapter read".into(),
            });
        }
        context
            .ensure_lease_current()
            .await
            .map_err(map_boundary_error)?;

        let state = tokio::select! {
            result = self.adapter_bridge.get_state(
                context.lease().tenant_id,
                &input.adapter_id,
                resource_id,
                &authorization_ids,
                &authorization_targets,
                &input.target,
            ) => result.map_err(map_adapter_error)?,
            _ = context.cancelled() => {
                return Err(JobHandlerError::Cancelled {
                    reason: "state collection was cancelled while reading Resource state".into(),
                });
            }
        };

        context
            .ensure_lease_current()
            .await
            .map_err(map_boundary_error)?;
        if !state.is_object() || contains_sensitive_key(&state) {
            return Err(execution_error(
                "unsafe_adapter_state_result",
                "The Adapter returned state that cannot be stored as safe Job evidence",
                false,
            ));
        }

        let result = json!({
            "operation": "resource.state.collect",
            "resource_id": resource_id,
            "adapter_id": input.adapter_id,
            "observed_state": state,
        });
        if serde_json::to_vec(&result).map_or(true, |encoded| encoded.len() > MAX_JOB_RESULT_BYTES)
        {
            return Err(execution_error(
                "state_result_too_large",
                "The collected Resource state exceeds the 64 KiB Job result limit",
                false,
            ));
        }
        Ok(result)
    }
}

pub fn register_production_handlers(
    registry: &mut crate::jobs::JobRegistry,
    db: DatabaseConnection,
    adapter_bridge: std::sync::Arc<dyn OperationsAdapterBridge>,
) -> Result<(), JobsError> {
    registry.register(
        RESOURCE_STATE_COLLECT_KIND,
        JobRetrySafety::Idempotent,
        ResourceStateCollectHandler::new(db, adapter_bridge),
    )
}

#[cfg(test)]
mod tests {
    use super::{RESOURCE_STATE_COLLECT_KIND, validate_state_collect_input};
    use serde_json::json;

    #[test]
    fn accepts_bounded_read_only_state_collection_input() {
        let input = validate_state_collect_input(json!({
            "adapter_id": "linux-native",
            "target": {"interface": "br0"}
        }))
        .expect("valid Adapter and target are accepted");
        assert_eq!(input.adapter_id, "linux-native");
        assert!(input.authorization_id.is_none());
        assert_eq!(input.target["interface"], "br0");
        assert_eq!(RESOURCE_STATE_COLLECT_KIND, "resource.state.collect");
    }

    #[test]
    fn rejects_unknown_or_unbounded_input_fields() {
        assert!(
            validate_state_collect_input(json!({
                "adapter_id": "linux-native",
                "target": {},
                "shell": "touch /tmp/marker"
            }))
            .is_err()
        );
        assert!(
            validate_state_collect_input(json!({
                "adapter_id": "../ansible",
                "target": {}
            }))
            .is_err()
        );
        assert!(
            validate_state_collect_input(json!({
                "adapter_id": "linux-native",
                "target": {"resource_id": "spoofed"}
            }))
            .is_err()
        );
        assert!(
            validate_state_collect_input(json!({
                "adapter_id": "linux-native",
                "target": {"ssh_password": "do-not-store"}
            }))
            .is_err()
        );
        let large_target = "x".repeat(17 * 1024);
        assert!(
            validate_state_collect_input(json!({
                "adapter_id": "linux-native",
                "target": {"selector": large_target}
            }))
            .is_err()
        );
    }
}
