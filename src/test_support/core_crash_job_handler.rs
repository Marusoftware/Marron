//! WorkPlan Job handler available only in the opt-in test-Core binary.
//!
//! This handler exercises the real Job -> Operation Run handoff and
//! Operations Apply / Verify / Rollback paths, but its only Adapter is the filesystem-gated
//! `CoreCrashGateAdapter`. It is deliberately not registered by production
//! Core and is NonReplayable so a crash after the external-start boundary is
//! reconciled as Indeterminate rather than replayed.

use async_trait::async_trait;
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseConnection, FromQueryResult, Statement, Value,
};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use uuid::Uuid;

use crate::{
    jobs::{JobContext, JobExecutionError, JobHandler, JobHandlerError, JobRetrySafety, JobsError},
    operations::{self, ExecutePlan, adapter::OperationsAdapterBridge},
};

pub const JOB_KIND: &str = "test.operations.phase";

#[derive(Clone)]
pub struct TestOperationsApplyJobHandler {
    db: DatabaseConnection,
    bridge: std::sync::Arc<dyn OperationsAdapterBridge>,
}

impl TestOperationsApplyJobHandler {
    pub fn new(
        db: DatabaseConnection,
        bridge: std::sync::Arc<dyn OperationsAdapterBridge>,
    ) -> Self {
        Self { db, bridge }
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
struct ApplyInput {
    operation_plan_id: Uuid,
    plan_digest: String,
    #[serde(default)]
    phase: Option<String>,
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

fn failed(code: &'static str, message: impl Into<String>) -> JobHandlerError {
    JobHandlerError::Failed(JobExecutionError::new(code, message, false))
}

fn map_job_error(error: JobsError) -> JobHandlerError {
    failed("job_resource_reservation_failed", error.to_string())
}

#[async_trait]
impl JobHandler for TestOperationsApplyJobHandler {
    async fn execute(
        &self,
        context: JobContext,
        payload: JsonValue,
    ) -> Result<JsonValue, JobHandlerError> {
        let job_payload: WorkPlanJobPayload = serde_json::from_value(payload).map_err(|_| {
            failed(
                "invalid_test_apply_job_payload",
                "The test WorkPlan Job payload is invalid",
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
            failed(
                "test_apply_task_binding_read_failed",
                "Could not load the test Task execution binding",
            )
        })?
        .ok_or_else(|| {
            failed(
                "test_apply_task_binding_not_found",
                "The Job is not linked to a WorkPlan Task in this Tenant",
            )
        })?;

        if binding.work_plan_id != job_payload.work_plan_id
            || binding.task_id != job_payload.task_id
            || binding.execution_number != job_payload.execution_number
            || binding.task_payload != job_payload.task_payload
            || binding.task_kind != JOB_KIND
            || binding.task_type != "automated"
            || binding.task_status != "running"
            || binding.work_plan_status != "in_progress"
        {
            return Err(failed(
                "test_apply_task_execution_binding_changed",
                "The test WorkPlan Task no longer matches this Job execution",
            ));
        }

        let input: ApplyInput = serde_json::from_value(binding.task_payload).map_err(|_| {
            failed(
                "invalid_test_apply_input",
                "The test Task payload must contain an Operation Plan ID and Plan digest",
            )
        })?;
        if input.plan_digest.is_empty() || input.plan_digest.len() > 128 {
            return Err(failed(
                "invalid_test_apply_plan_digest",
                "The test Task Plan digest is invalid",
            ));
        }

        let targets: Vec<ResourceTarget> = fetch_all(
            &self.db,
            "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
            vec![context.lease().tenant_id.into(), binding.work_plan_id.into()],
        )
        .await
        .map_err(|_| {
            failed(
                "test_apply_resource_targets_read_failed",
                "Could not load the test WorkPlan Resource targets",
            )
        })?;
        if targets.is_empty() {
            return Err(failed(
                "test_apply_resource_targets_empty",
                "The test WorkPlan must target at least one Resource",
            ));
        }
        let resource_ids = targets
            .into_iter()
            .map(|target| target.resource_id)
            .collect::<Vec<_>>();

        context
            .reserve_resources_for_operations(&resource_ids)
            .await
            .map_err(map_job_error)?;

        let phase = input.phase.as_deref().unwrap_or("apply");
        let execute_input = ExecutePlan {
            plan_digest: input.plan_digest,
        };
        let response = match phase {
            "apply" => {
                operations::apply_plan_for_job(
                    &self.db,
                    self.bridge.as_ref(),
                    context.lease(),
                    input.operation_plan_id,
                    execute_input,
                )
                .await
            }
            "verify" => {
                operations::verify_plan_for_job(
                    &self.db,
                    self.bridge.as_ref(),
                    context.lease(),
                    input.operation_plan_id,
                    execute_input,
                )
                .await
            }
            "rollback" => {
                operations::rollback_plan_for_job(
                    &self.db,
                    self.bridge.as_ref(),
                    context.lease(),
                    input.operation_plan_id,
                    execute_input,
                )
                .await
            }
            _ => {
                return Err(failed(
                    "invalid_test_operations_phase",
                    "The test Task phase must be apply, verify, or rollback",
                ));
            }
        }
        .map_err(|error| failed("test_operations_phase_failed", error.to_string()))?;
        if response.run.status != "succeeded" {
            return Err(failed(
                "test_operations_phase_not_succeeded",
                format!(
                    "Test Operations {phase} completed with Run status {}",
                    response.run.status,
                ),
            ));
        }

        Ok(json!({
            "operation_plan_id": input.operation_plan_id,
            "operation_run_id": response.run.id,
            "phase": phase,
            "test_only": true,
        }))
    }
}

pub fn register(
    registry: &mut crate::jobs::JobRegistry,
    db: DatabaseConnection,
    bridge: std::sync::Arc<dyn OperationsAdapterBridge>,
) -> Result<(), JobsError> {
    registry.register(
        JOB_KIND,
        JobRetrySafety::NonReplayable,
        TestOperationsApplyJobHandler::new(db, bridge),
    )
}
